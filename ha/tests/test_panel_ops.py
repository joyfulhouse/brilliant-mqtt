"""panel_ops recipes against FakeShell — command sequences and parsing."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import os
import re
import secrets
import shlex
import socket
import subprocess
import sys
import tarfile
import threading
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from uuid import UUID

import asyncssh
import pytest

from custom_components.brilliant_mqtt import panel_inspection, panel_ops
from custom_components.brilliant_mqtt.const import (
    BUS_WATCHDOG_SERVICE_NAME,
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_WIFI_WATCHDOG,
    HA_MIRROR_SERVICE_NAME,
    HUE_CA_TIMER_NAME,
    PANEL_BUS_WATCHDOG_DIR,
    PANEL_BUS_WATCHDOG_UNIT_FILE,
    PANEL_CURRENT_LINK,
    PANEL_ENV_FILE,
    PANEL_HA_MIRROR_APP_DIR,
    PANEL_HA_MIRROR_ENV_FILE,
    PANEL_HA_MIRROR_STAGED_DIR,
    PANEL_HA_MIRROR_UNIT_FILE,
    PANEL_HA_MIRROR_VAR_DIR,
    PANEL_MQTT_TLS_DIR,
    PANEL_UNIT_FILE,
    PANEL_VAR_DIR,
    PANEL_VERSION_FILE,
    PANEL_VOICE_ENV_FILE,
    PANEL_VOICE_STAGED_DIR,
    PANEL_VOICE_UNIT_FILE,
    PANEL_VOICE_VAR_DIR,
    PANEL_VOICE_VERSION_FILE,
    PANEL_WIFI_WATCHDOG_DIR,
    PANEL_WIFI_WATCHDOG_UNIT_FILE,
    SERVICE_NAME,
    VOICE_SERVICE_NAME,
    WIFI_WATCHDOG_SERVICE_NAME,
)
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity, RollbackBaseline
from custom_components.brilliant_mqtt.setup_protocol import PreflightRequest
from custom_components.brilliant_mqtt.shell import PanelProcess, PanelShell, RunResult
from tests.fakes import FakePanelProcess, FakeShell

_SLIDER_ORIGINAL_B64 = (
    "CAABAAAAAAsAAgAAAApodWVfYnJpZGdlCwADAAAAGTAwMTc4OEZGRkUyQ0E0ODJfZ3JvdXBfODMI"
    "AAYAAAAADAAHDwABDAAAAAELAAEAAAAKaHVlX2JyaWRnZQsAAgAAABkwMDE3ODhGRkZFMkNBNDgy"
    "X2dyb3VwXzgzAAAA"
)

_FULL_INSPECT = RunResult(
    0,
    "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n9.9.9\n",
    "",
)
_EXPECTED_ENV_MQTT_CA_PATH = "/var/brilliant-mqtt/tls/mqtt-ca-0fa6a631898df0f5.pem"
_TEST_MQTT_CA = b"test-ca\n"
_TEST_MQTT_CA_DIGEST = hashlib.sha256(_TEST_MQTT_CA).hexdigest()
_TEST_MQTT_CA_PATH = f"/var/brilliant-mqtt/tls/mqtt-ca-{_TEST_MQTT_CA_DIGEST[:16]}.pem"
_TEMP_TOKEN = "0" * 32


@pytest.fixture(autouse=True)
def staged_recipe_identity_inputs(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recipe tests fake hashing; real staged admission is rehearsed in canary tests."""
    if not request.node.name.startswith(("test_stage_", "test_activate_")):
        return
    candidates = {
        component: ReleaseIdentity("0.6.0", 1, "d" * 64, None, "candidate")
        for component in (COMPONENT_BRIDGE, COMPONENT_WIFI_WATCHDOG, COMPONENT_BUS_WATCHDOG)
    }

    async def local(_path: str) -> dict[str, ReleaseIdentity]:
        return candidates

    async def remote(_shell: object, staged: panel_ops.StagedRelease) -> dict[str, ReleaseIdentity]:
        return {key: candidates[key] for key in staged.selected_components}

    async def publish(
        _shell: object,
        admission: panel_ops.ReleaseAdmission,
        component: str,
    ) -> None:
        admission.incumbent[component] = replace(candidates[component], layout="release_link")

    monkeypatch.setattr(panel_ops, "candidate_identities", local)
    monkeypatch.setattr(panel_ops, "_read_staged_identities", remote)
    monkeypatch.setattr(panel_ops, "_complete_identity", publish)


_TEST_MQTT_CA_TEMP_PATH = f"{_TEST_MQTT_CA_PATH}.tmp-{_TEMP_TOKEN}"
_VERIFY_MQTT_CA_COMMAND = f"/usr/bin/sha256sum -- {_TEST_MQTT_CA_TEMP_PATH}"
_PROMOTE_MQTT_CA_COMMAND = f"ln {_TEST_MQTT_CA_TEMP_PATH} {_TEST_MQTT_CA_PATH}"
_COMPARE_MQTT_CA_COMMAND = (
    f"test -f {_TEST_MQTT_CA_PATH} && test ! -L {_TEST_MQTT_CA_PATH} "
    f"&& cmp -s {_TEST_MQTT_CA_TEMP_PATH} {_TEST_MQTT_CA_PATH}"
)
_STAT_MQTT_CA_MODE_COMMAND = f"stat -c %a -- {_TEST_MQTT_CA_PATH}"
_CLEAN_MQTT_CA_TEMP_COMMAND = f"rm -f {_TEST_MQTT_CA_TEMP_PATH}"


def _private_key_pem(secret: str) -> bytes:
    """Build rejected private-key material without embedding a scanner signature."""
    label = "PRIVATE KEY"
    return f"-----BEGIN {label}-----\n{secret}\n-----END {label}-----\n".encode()


async def _connected[ShellT: FakeShell](shell: ShellT) -> ShellT:
    await shell.connect()
    return shell


def _assert_valid_posix_shell(command: str) -> None:
    parsed = subprocess.run(
        ["sh", "-n"],
        input=command,
        text=True,
        capture_output=True,
        check=False,
    )
    assert parsed.returncode == 0, parsed.stderr


def _noop_boundary() -> None:
    pass


async def test_inspect_parses_healthy_panel() -> None:
    shell = await _connected(FakeShell(responses={panel_ops.INSPECT_COMMAND: _FULL_INSPECT}))
    state = await panel_ops.inspect_panel(shell)
    assert state == panel_ops.PanelState(
        unit_present=True,
        env_present=True,
        enabled=True,
        active=True,
        staged_unit_present=True,
        staged_env_present=True,
        payload_present=True,
        payload_version="9.9.9",
    )


async def test_inspect_parses_wiped_etc() -> None:
    wiped = RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\nsunit=1\nsenv=1\n9.9.9\n", "")
    shell = await _connected(FakeShell(responses={panel_ops.INSPECT_COMMAND: wiped}))
    state = await panel_ops.inspect_panel(shell)
    assert not state.unit_present and not state.env_present
    assert state.staged_unit_present and state.staged_env_present
    assert state.payload_version == "9.9.9"


async def test_inspect_handles_pre_integration_install() -> None:
    legacy = RunResult(0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=0\nsenv=0\n", "")
    shell = await _connected(FakeShell(responses={panel_ops.INSPECT_COMMAND: legacy}))
    state = await panel_ops.inspect_panel(shell)
    assert state.payload_version is None
    assert not state.staged_unit_present


async def test_inspect_detects_absent_payload() -> None:
    """A never-installed (or code-wiped) panel: no app/+vendor/ → payload_present False.

    This is the signal async_repair uses to deploy the agent code before enabling the
    unit, so the Repair button can bootstrap a code-less panel instead of enabling a
    unit whose ExecStart points at nothing.
    """
    fresh = RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\nsunit=0\nsenv=0\npayload=0\n", "")
    shell = await _connected(FakeShell(responses={panel_ops.INSPECT_COMMAND: fresh}))
    state = await panel_ops.inspect_panel(shell)
    assert state.payload_present is False
    # The probe checks the actual entrypoint the unit runs (not just an app/ dir that
    # could be empty) plus the vendored deps — not inferred.
    assert f"{PANEL_VAR_DIR}/app/brilliant_mqtt/__main__.py" in panel_ops.INSPECT_COMMAND
    assert f"test -d {PANEL_VAR_DIR}/vendor" in panel_ops.INSPECT_COMMAND


def test_render_env_matches_agent_config_contract() -> None:
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=1,
        mqtt_host="192.168.1.250",
        mqtt_port=1883,
        mqtt_username="brilliant",
        mqtt_password="secret",
        scene_bridge_enabled=True,
    )
    # String values are systemd-double-quoted; the int fields stay bare.
    assert env.splitlines() == [
        'BRILLIANT_PANEL="office"',
        'MQTT_HOST="192.168.1.250"',
        "MQTT_PORT=1883",
        'MQTT_USERNAME="brilliant"',
        'MQTT_PASSWORD="secret"',
        "MQTT_TLS_ENABLED=0",
        "RETAINED_TOPICS_FILE=/var/brilliant-mqtt/state/owned-topics.json",
        "MESH_PRIORITY=1",
        "SCENE_BRIDGE_ENABLED=1",
        "LOG_LEVEL=INFO",
    ]


def test_render_env_emits_optional_agent_cadence_overrides() -> None:
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=1,
        mqtt_host="192.168.1.250",
        mqtt_port=1883,
        mqtt_username="brilliant",
        mqtt_password="secret",
        hot_poll_seconds=5,
        resync_seconds=900,
    )

    parsed = panel_ops.parse_env(env)
    assert parsed["HOT_POLL_SECONDS"] == "5"
    assert parsed["RESYNC_SECONDS"] == "900"


@pytest.mark.parametrize(
    ("hot_poll_seconds", "resync_seconds", "error"),
    (
        (-1, None, "invalid_hot_poll_seconds"),
        (61, None, "invalid_hot_poll_seconds"),
        (True, None, "invalid_hot_poll_seconds"),
        (None, 59, "invalid_resync_seconds"),
        (None, 86401, "invalid_resync_seconds"),
        (None, False, "invalid_resync_seconds"),
    ),
)
def test_render_env_rejects_invalid_agent_cadence_overrides(
    hot_poll_seconds: int | None,
    resync_seconds: int | None,
    error: str,
) -> None:
    with pytest.raises(ValueError, match=error):
        panel_ops.render_env(
            panel="office",
            mesh_priority=1,
            mqtt_host="192.168.1.250",
            mqtt_port=1883,
            mqtt_username="brilliant",
            mqtt_password="secret",
            hot_poll_seconds=hot_poll_seconds,
            resync_seconds=resync_seconds,
        )


def test_render_env_custom_tls_uses_only_content_addressed_ca_path() -> None:
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=1,
        mqtt_host='broker "quoted".example',
        mqtt_port=8883,
        mqtt_username='fleet # "user"',
        mqtt_password='p#a"s\\word',
        mqtt_tls_enabled=True,
        mqtt_tls_ca_file=_EXPECTED_ENV_MQTT_CA_PATH,
    )

    assert "MQTT_TLS_ENABLED=1\n" in env
    assert f"MQTT_TLS_CA_FILE={_EXPECTED_ENV_MQTT_CA_PATH}\n" in env
    assert "RETAINED_TOPICS_FILE=/var/brilliant-mqtt/state/owned-topics.json\n" in env
    assert "test-ca" not in env
    assert "test-ca" not in repr(env)
    parsed = panel_ops.parse_env(env)
    assert parsed["MQTT_HOST"] == 'broker "quoted".example'
    assert parsed["MQTT_USERNAME"] == 'fleet # "user"'
    assert parsed["MQTT_PASSWORD"] == 'p#a"s\\word'


@pytest.mark.parametrize(
    ("tls_enabled", "expected_tls_line"),
    [(False, "MQTT_TLS_ENABLED=0"), (True, "MQTT_TLS_ENABLED=1")],
)
def test_render_env_without_custom_ca_uses_plaintext_or_system_trust(
    tls_enabled: bool,
    expected_tls_line: str,
) -> None:
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=1,
        mqtt_host="broker.example",
        mqtt_port=8883 if tls_enabled else 1883,
        mqtt_username="fleet",
        mqtt_password="password",
        mqtt_tls_enabled=tls_enabled,
    )

    assert expected_tls_line in env.splitlines()
    assert "MQTT_TLS_CA_FILE=" not in env
    assert "RETAINED_TOPICS_FILE=/var/brilliant-mqtt/state/owned-topics.json" in env.splitlines()


def test_render_env_rejects_custom_ca_path_without_tls() -> None:
    with pytest.raises(ValueError, match="mqtt_tls_ca_file_requires_tls"):
        panel_ops.render_env(
            panel="office",
            mesh_priority=1,
            mqtt_host="broker.example",
            mqtt_port=1883,
            mqtt_username="fleet",
            mqtt_password="password",
            mqtt_tls_enabled=False,
            mqtt_tls_ca_file=_EXPECTED_ENV_MQTT_CA_PATH,
        )


@pytest.mark.parametrize("tls_enabled", ["true", "false", 0, 1, None])
def test_render_env_rejects_non_boolean_tls_flag(tls_enabled: object) -> None:
    with pytest.raises(ValueError, match="invalid_mqtt_tls_enabled"):
        panel_ops.render_env(
            panel="office",
            mesh_priority=1,
            mqtt_host="broker.example",
            mqtt_port=8883,
            mqtt_username="fleet",
            mqtt_password="password",
            mqtt_tls_enabled=tls_enabled,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    "ca_path",
    [
        "/var/brilliant-mqtt/tls/mqtt-ca-0fa6a631898df0f5.pem\nLD_PRELOAD=/tmp/evil.so",
        "/tmp/mqtt-ca-0fa6a631898df0f5.pem",
        "/var/brilliant-mqtt/tls/../mqtt-ca-0fa6a631898df0f5.pem",
        "/var/brilliant-mqtt/tls/mqtt-ca-0FA6A631898DF0F5.pem",
        "/var/brilliant-mqtt/tls/mqtt-ca-0fa6a631898df0f5.pem ",
    ],
)
def test_render_env_rejects_unmanaged_or_injectable_ca_path(ca_path: str) -> None:
    with pytest.raises(ValueError, match="invalid_mqtt_tls_ca_file"):
        panel_ops.render_env(
            panel="office",
            mesh_priority=1,
            mqtt_host="broker.example",
            mqtt_port=8883,
            mqtt_username="fleet",
            mqtt_password="password",
            mqtt_tls_enabled=True,
            mqtt_tls_ca_file=ca_path,
        )


def _password_line(password: str) -> str:
    """Render with *password* and return just the MQTT_PASSWORD env line."""
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="h",
        mqtt_port=1883,
        mqtt_username="u",
        mqtt_password=password,
    )
    lines = [line for line in env.split("\n") if line.startswith("MQTT_PASSWORD=")]
    assert len(lines) == 1
    return lines[0]


@pytest.mark.parametrize("ctrl", ["pass\nword", "pass\rword", "pass\x00word"])
def test_render_env_rejects_control_characters(ctrl: str) -> None:
    with pytest.raises(ValueError, match="control characters"):
        panel_ops.render_env(
            panel="office",
            mesh_priority=0,
            mqtt_host="h",
            mqtt_port=1883,
            mqtt_username="u",
            mqtt_password=ctrl,
        )


@pytest.mark.parametrize(
    "invalid_character",
    [
        "\ufeff",
        "\ufdd0",
        "\ufdef",
        "\ufffe",
        "\uffff",
        "\U0001fffe",
        "\U0010ffff",
        "\ud800",
    ],
)
def test_render_env_rejects_systemd_invalid_unicode(
    invalid_character: str,
) -> None:
    with pytest.raises(ValueError, match="environment values"):
        panel_ops.render_env(
            panel="office",
            mesh_priority=0,
            mqtt_host="h",
            mqtt_port=1883,
            mqtt_username="u",
            mqtt_password=f"before{invalid_character}after",
        )


@pytest.mark.parametrize(
    "password",
    [
        "trailing\\",  # trailing backslash must not splice the next line
        'has"quote',  # embedded double-quote
        "#comment-like",  # leading # must not comment the var out
        "space sep arated",  # spaces must survive (no word-splitting)
        "dollar$VAR-ish",  # literal $ should round-trip through our quoting
    ],
)
def test_render_env_password_round_trips_through_systemd_quoting(password: str) -> None:
    line = _password_line(password)
    key, _, value = line.partition("=")
    assert key == "MQTT_PASSWORD"
    # The value is double-quoted and parse_env (production) recovers the original input.
    assert value.startswith('"') and value.endswith('"')
    assert panel_ops.parse_env(line)["MQTT_PASSWORD"] == password


def test_parse_env_round_trips_render_env() -> None:
    """parse_env recovers every value render_env wrote (the adopt-installed path)."""
    env = panel_ops.render_env(
        panel="office-bath",
        mesh_priority=7,
        mqtt_host="192.168.1.250",
        mqtt_port=8883,
        mqtt_username="brilliant",
        mqtt_password='p#a"s\\s',  # the hostile chars _env_quote escapes
        scene_bridge_enabled=False,
    )
    assert panel_ops.parse_env(env) == {
        "BRILLIANT_PANEL": "office-bath",
        "MQTT_HOST": "192.168.1.250",
        "MQTT_PORT": "8883",
        "MQTT_USERNAME": "brilliant",
        "MQTT_PASSWORD": 'p#a"s\\s',
        "MQTT_TLS_ENABLED": "0",
        "RETAINED_TOPICS_FILE": "/var/brilliant-mqtt/state/owned-topics.json",
        "MESH_PRIORITY": "7",
        "SCENE_BRIDGE_ENABLED": "0",
        "LOG_LEVEL": "INFO",
    }


@pytest.mark.parametrize(
    "password",
    [
        "trailing\\",
        'has"quote',
        "#comment-like",
        "space sep arated",
        "dollar$VAR-ish",
        "vertical\vtab",
        "form\ffeed",
        "next\x85line",
        "unicode\u2028line",
        "unicode\u2029paragraph",
    ],
)
def test_parse_env_recovers_quoted_password(password: str) -> None:
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="h",
        mqtt_port=1883,
        mqtt_username="u",
        mqtt_password=password,
    )
    assert panel_ops.parse_env(env)["MQTT_PASSWORD"] == password


def test_render_env_round_trips_through_deployed_preflight_parser(
    tmp_path: Path,
) -> None:
    command_substitution = tmp_path / "must-not-exist"
    password = f'before"\\$HOME$(touch {command_substitution})`id`\v\f\x85\u2028\u2029after'
    deployment_id = "1234567812344abc8def1234567890ab"
    environment_file = tmp_path / "brilliant-mqtt.env"
    environment_file.write_text(
        panel_ops.render_env(
            panel="office",
            mesh_priority=0,
            mqtt_host="broker.internal.example",
            mqtt_port=1883,
            mqtt_username="u",
            mqtt_password=password,
            deployment_id=deployment_id,
        ),
        encoding="utf-8",
    )
    payload_app = Path(panel_ops.__file__).parent / "agent_payload" / "app"
    process_environment = dict(os.environ)
    process_environment.update(
        {
            "PYTHONPATH": str(payload_app),
            "EXPECTED_PASSWORD": password,
            "EXPECTED_DEPLOYMENT_ID": deployment_id,
        }
    )
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import os,sys;"
                "from brilliant_mqtt.preflight import _settings_from_environment_file;"
                "s=_settings_from_environment_file(sys.argv[1]);"
                "raise SystemExit(0 if "
                "s.mqtt_password==os.environ['EXPECTED_PASSWORD'] and "
                "s.deployment_id==os.environ['EXPECTED_DEPLOYMENT_ID'] else 2)"
            ),
            str(environment_file),
        ],
        check=False,
        capture_output=True,
        env=process_environment,
        text=True,
        timeout=5.0,
    )

    assert completed.returncode == 0
    assert completed.stdout == ""
    assert completed.stderr == ""
    assert not command_substitution.exists()


def test_release_ca_detection_uses_only_literal_lf_records() -> None:
    ca_path = f"{_CANDIDATE_RELEASE}/mqtt-ca.pem"
    environment = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="h",
        mqtt_port=8883,
        mqtt_username="u",
        mqtt_password=f'before\u2028{panel_ops.ENV_MQTT_TLS_CA_FILE}="not-an-assignment"',
        mqtt_tls_enabled=True,
        mqtt_tls_ca_file=ca_path,
    )

    assert panel_ops._mqtt_ca_environment_assignments(environment) == (
        f"{panel_ops.ENV_MQTT_TLS_CA_FILE}={ca_path}",
    )


def test_parse_env_skips_blank_and_comment_lines() -> None:
    parsed = panel_ops.parse_env('# a comment\n\nBRILLIANT_PANEL="office"\n   \nMQTT_PORT=1883\n')
    assert parsed == {"BRILLIANT_PANEL": "office", "MQTT_PORT": "1883"}


def test_parse_env_leaves_foreign_escapes_literal() -> None:
    r"""_env_quote only emits \\ and \"; any other backslash run in a hand-deployed
    file must round-trip byte-for-byte, not collapse (\n must stay \n, not become n)."""
    assert panel_ops.parse_env(r'MQTT_PASSWORD="a\nb"') == {"MQTT_PASSWORD": r"a\nb"}
    assert panel_ops.parse_env(r'X="v\$z"') == {"X": r"v\$z"}
    # The two sequences we DO unescape still work.
    assert panel_ops.parse_env(r'Y="a\\b\"c"') == {"Y": r'a\b"c'}


async def test_read_env_cats_and_parses_the_live_env_file() -> None:
    env_text = panel_ops.render_env(
        panel="office",
        mesh_priority=2,
        mqtt_host="h",
        mqtt_port=1883,
        mqtt_username="u",
        mqtt_password="pw",
    )
    shell = await _connected(
        FakeShell(responses={f"cat {PANEL_ENV_FILE}": RunResult(0, env_text, "")})
    )
    parsed = await panel_ops.read_env(shell)
    assert parsed["BRILLIANT_PANEL"] == "office"
    assert parsed["MESH_PRIORITY"] == "2"
    assert shell.commands == [f"cat {PANEL_ENV_FILE}"]


def test_mqtt_tls_guard_command_is_valid_posix_shell() -> None:
    _assert_valid_posix_shell(panel_ops.MQTT_TLS_GUARD_COMMAND)


async def test_write_env_writes_only_env_to_etc_and_staged() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.write_env(shell, "ENVDATA")
    # Only the env file (no unit), both locations, 0600.
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        ("/etc/brilliant-mqtt.env", 0o600),
        ("/var/brilliant-mqtt/system/brilliant-mqtt.env", 0o600),
    ]
    assert shell.commands == [
        panel_ops.MQTT_TLS_GUARD_COMMAND,
        "mkdir -p /var/brilliant-mqtt/system",
    ]


async def test_write_env_refuses_existing_tls_to_plaintext_before_mutation() -> None:
    desired = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="broker",
        mqtt_port=1883,
        mqtt_username="fleet",
        mqtt_password="password",
    )
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(
                    0,
                    # The live file may be plaintext while the OTA-proof staged
                    # copy still carries the operator's TLS configuration.
                    "MQTT_TLS_ENABLED=0\nMQTT_TLS_ENABLED='true'\n",
                    "",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_tls_downgrade_refused") as exc_info:
        await panel_ops.write_env(shell, desired)

    message = str(exc_info.value)
    assert "cannot round-trip TLS settings" in message
    assert "manual lifecycle management" in message
    assert "configure MQTT TLS in Home Assistant" not in message
    assert shell.commands == [panel_ops.MQTT_TLS_GUARD_COMMAND]
    assert PANEL_ENV_FILE in panel_ops.MQTT_TLS_GUARD_COMMAND
    assert "/var/brilliant-mqtt/system/brilliant-mqtt.env" in (panel_ops.MQTT_TLS_GUARD_COMMAND)
    assert shell.uploads == []


async def test_write_env_refuses_ambiguous_existing_tls_assignment() -> None:
    desired = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="broker",
        mqtt_port=1883,
        mqtt_username="fleet",
        mqtt_password="password",
    )
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(
                    0,
                    r"MQTT_TLS_ENABLED=t\rue" + "\n",
                    "",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_tls_downgrade_refused"):
        await panel_ops.write_env(shell, desired)

    assert shell.commands == [panel_ops.MQTT_TLS_GUARD_COMMAND]
    assert shell.uploads == []


@pytest.mark.parametrize(
    "existing",
    [
        "MQTT_TLS_ENABLED=0\n",
        "MQTT_TLS_ENABLED='false'\n",
        'MQTT_TLS_ENABLED="off"\n',
        "MQTT_TLS_ENABLED=no\n",
    ],
)
async def test_write_env_accepts_provably_plaintext_existing_env(existing: str) -> None:
    desired = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="broker",
        mqtt_port=1883,
        mqtt_username="fleet",
        mqtt_password="password",
    )
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(0, existing, ""),
            }
        )
    )

    await panel_ops.write_env(shell, desired)

    assert len(shell.uploads) == 2


async def test_write_env_tls_destination_needs_no_existing_env_probe() -> None:
    desired = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="broker",
        mqtt_port=8883,
        mqtt_username="fleet",
        mqtt_password="password",
        mqtt_tls_enabled=True,
    )
    shell = await _connected(
        FakeShell(
            run_errors={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RuntimeError("must not probe"),
            }
        )
    )

    await panel_ops.write_env(shell, desired)

    assert panel_ops.MQTT_TLS_GUARD_COMMAND not in shell.commands


async def test_write_env_raises_when_mkdir_fails() -> None:
    shell = await _connected(
        FakeShell(responses={"mkdir -p /var/brilliant-mqtt/system": RunResult(1, "", "denied\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.write_env(shell, "ENVDATA")
    assert shell.uploads == []


async def test_stage_mqtt_ca_verifies_temp_then_promotes_without_writing_final(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{_TEST_MQTT_CA_DIGEST}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                )
            }
        )
    )

    path = await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert path == _EXPECTED_ENV_MQTT_CA_PATH == _TEST_MQTT_CA_PATH
    assert shell.commands == [
        "mkdir -p /var/brilliant-mqtt/tls",
        _VERIFY_MQTT_CA_COMMAND,
        _PROMOTE_MQTT_CA_COMMAND,
        _CLEAN_MQTT_CA_TEMP_COMMAND,
    ]
    assert shell.uploads == [(_TEST_MQTT_CA_TEMP_PATH, _TEST_MQTT_CA, 0o644)]
    assert all(path != _TEST_MQTT_CA_PATH for path, _data, _mode in shell.uploads)


async def test_stage_mqtt_ca_repeat_compares_existing_file_without_replacing_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{_TEST_MQTT_CA_DIGEST}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
                _PROMOTE_MQTT_CA_COMMAND: RunResult(1, "", "File exists\n"),
                _COMPARE_MQTT_CA_COMMAND: RunResult(0, "", ""),
                _STAT_MQTT_CA_MODE_COMMAND: RunResult(0, "644\n", ""),
            }
        )
    )

    assert await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA) == _TEST_MQTT_CA_PATH
    assert shell.commands[-4:] == [
        _PROMOTE_MQTT_CA_COMMAND,
        _COMPARE_MQTT_CA_COMMAND,
        _STAT_MQTT_CA_MODE_COMMAND,
        _CLEAN_MQTT_CA_TEMP_COMMAND,
    ]
    assert shell.uploads == [(_TEST_MQTT_CA_TEMP_PATH, _TEST_MQTT_CA, 0o644)]


@pytest.mark.parametrize("mode", ["600", "666"])
async def test_stage_mqtt_ca_rejects_exact_existing_bytes_with_wrong_mode(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{_TEST_MQTT_CA_DIGEST}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
                _PROMOTE_MQTT_CA_COMMAND: RunResult(1, "", "File exists\n"),
                _COMPARE_MQTT_CA_COMMAND: RunResult(0, "", ""),
                _STAT_MQTT_CA_MODE_COMMAND: RunResult(0, f"{mode}\n", ""),
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_ca_promotion_failed"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert shell.commands[-1] == _CLEAN_MQTT_CA_TEMP_COMMAND
    assert all("chmod" not in command for command in shell.commands)
    assert all(path != _TEST_MQTT_CA_PATH for path, _data, _mode in shell.uploads)


async def test_stage_mqtt_ca_rejects_conflicting_existing_file_and_cleans_temp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{_TEST_MQTT_CA_DIGEST}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
                _PROMOTE_MQTT_CA_COMMAND: RunResult(1, "", "File exists\n"),
                _COMPARE_MQTT_CA_COMMAND: RunResult(1, "", ""),
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_ca_promotion_failed"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert shell.commands[-1] == _CLEAN_MQTT_CA_TEMP_COMMAND
    assert all(path != _TEST_MQTT_CA_PATH for path, _data, _mode in shell.uploads)


async def test_stage_mqtt_ca_rejects_remote_digest_mismatch_before_promotion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{'0' * 64}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_ca_verification_failed"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert _PROMOTE_MQTT_CA_COMMAND not in shell.commands
    assert shell.commands[-1] == _CLEAN_MQTT_CA_TEMP_COMMAND


async def test_stage_mqtt_ca_rejects_missing_remote_digest_and_cleans_temp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(0, "", ""),
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_ca_verification_failed"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert _PROMOTE_MQTT_CA_COMMAND not in shell.commands
    assert shell.commands[-1] == _CLEAN_MQTT_CA_TEMP_COMMAND


async def test_stage_mqtt_ca_interruption_cleans_only_its_unique_temp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(run_errors={_VERIFY_MQTT_CA_COMMAND: ConnectionError("transport interrupted")})
    )

    with pytest.raises(ConnectionError, match="transport interrupted"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert shell.commands[-1] == _CLEAN_MQTT_CA_TEMP_COMMAND
    assert f"rm -f {_TEST_MQTT_CA_PATH}" not in shell.commands


async def test_stage_mqtt_ca_cleanup_failure_does_not_replace_verification_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{'0' * 64}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
                _CLEAN_MQTT_CA_TEMP_COMMAND: RunResult(1, "", "cleanup failed\n"),
            }
        )
    )

    with pytest.raises(
        panel_ops.PanelOpError,
        match="^mqtt_ca_verification_failed$",
    ):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)


async def test_stage_mqtt_ca_new_cancellation_during_cleanup_wins_over_primary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    cleanup_entered = asyncio.Event()
    cleanup_gate = asyncio.Event()

    class BlockingCleanupShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if command == _CLEAN_MQTT_CA_TEMP_COMMAND:
                self._require_connected()
                self.commands.append(command)
                cleanup_entered.set()
                await cleanup_gate.wait()
                return RunResult(0, "", "")
            return await super().run(command)

    shell = await _connected(
        BlockingCleanupShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{'0' * 64}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
            }
        )
    )
    task = asyncio.create_task(panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA))
    await asyncio.wait_for(cleanup_entered.wait(), timeout=1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize(
    "primary",
    [ConnectionError("transport interrupted"), asyncio.CancelledError()],
)
async def test_stage_mqtt_ca_cleanup_failure_preserves_transport_or_cancellation(
    monkeypatch: pytest.MonkeyPatch,
    primary: BaseException,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)

    class PrimaryFailureShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if command == _VERIFY_MQTT_CA_COMMAND:
                self._require_connected()
                self.commands.append(command)
                raise primary
            return await super().run(command)

    shell = await _connected(
        PrimaryFailureShell(
            responses={
                _CLEAN_MQTT_CA_TEMP_COMMAND: RunResult(1, "", "cleanup failed\n"),
            },
        )
    )

    with pytest.raises(type(primary)) as caught:
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert caught.value is primary


async def test_stage_mqtt_ca_success_surfaces_temp_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secrets, "token_hex", lambda length: _TEMP_TOKEN)
    shell = await _connected(
        FakeShell(
            responses={
                _VERIFY_MQTT_CA_COMMAND: RunResult(
                    0,
                    f"{_TEST_MQTT_CA_DIGEST}  {_TEST_MQTT_CA_TEMP_PATH}\n",
                    "",
                ),
                _CLEAN_MQTT_CA_TEMP_COMMAND: RunResult(1, "", "cleanup failed\n"),
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)


@pytest.mark.parametrize(
    "ca_bytes",
    [
        None,
        "",
        bytearray(_TEST_MQTT_CA),
        b"",
        _private_key_pem("secret"),
        _TEST_MQTT_CA + _private_key_pem("secret"),
    ],
)
async def test_stage_mqtt_ca_rejects_invalid_or_private_material_before_shell(
    ca_bytes: object,
) -> None:
    shell = await _connected(FakeShell())

    with pytest.raises(ValueError, match="invalid_mqtt_tls_ca"):
        await panel_ops.stage_mqtt_ca(shell, ca_bytes)  # type: ignore[arg-type]

    assert shell.commands == []
    assert shell.uploads == []


async def test_stage_mqtt_ca_mkdir_failure_prevents_upload() -> None:
    mkdir = "mkdir -p /var/brilliant-mqtt/tls"
    shell = await _connected(FakeShell(responses={mkdir: RunResult(1, "", "permission denied\n")}))

    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.stage_mqtt_ca(shell, _TEST_MQTT_CA)

    assert shell.commands == [mkdir]
    assert shell.uploads == []


async def test_ensure_configs_writes_etc_and_staged_copies_then_reloads() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.ensure_configs(shell, unit_content="UNIT", env_content="ENV")
    # /etc unit (0644) + /etc env (0600) + staged copies of both (same modes).
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        ("/etc/systemd/system/brilliant-mqtt.service", 0o644),
        ("/etc/brilliant-mqtt.env", 0o600),
        ("/var/brilliant-mqtt/system/brilliant-mqtt.service", 0o644),
        ("/var/brilliant-mqtt/system/brilliant-mqtt.env", 0o600),
    ]
    assert shell.commands[0] == panel_ops.MQTT_TLS_GUARD_COMMAND
    assert shell.commands[1] == "mkdir -p /var/brilliant-mqtt/system"
    assert shell.commands[-1] == "systemctl daemon-reload"


async def test_ensure_configs_refuses_existing_tls_to_plaintext_before_mutation() -> None:
    desired = panel_ops.render_env(
        panel="office",
        mesh_priority=0,
        mqtt_host="broker",
        mqtt_port=1883,
        mqtt_username="fleet",
        mqtt_password="password",
    )
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(
                    0,
                    ' MQTT_TLS_ENABLED = "true"\n',
                    "",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="mqtt_tls_downgrade_refused"):
        await panel_ops.ensure_configs(shell, unit_content="UNIT", env_content=desired)

    assert shell.commands == [panel_ops.MQTT_TLS_GUARD_COMMAND]
    assert shell.uploads == []


async def test_tls_guard_probe_failure_is_fail_closed_before_mutation() -> None:
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(
                    2,
                    "",
                    "permission denied\n",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="exited 2"):
        await panel_ops.ensure_configs(shell, unit_content="UNIT", env_content="ENV")

    assert shell.commands == [panel_ops.MQTT_TLS_GUARD_COMMAND]
    assert shell.uploads == []


async def test_ensure_configs_raises_when_mkdir_fails() -> None:
    failing_mkdir = "mkdir -p /var/brilliant-mqtt/system"
    shell = await _connected(
        FakeShell(responses={failing_mkdir: RunResult(1, "", "permission denied\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.ensure_configs(shell, unit_content="UNIT", env_content="ENV")
    # Failed precondition → no files written.
    assert shell.uploads == []


async def test_enable_now_and_journal() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.journal_command(50): RunResult(0, "log line\n", "")})
    )
    await panel_ops.enable_now(shell)
    assert "systemctl enable --now brilliant-mqtt" in shell.commands
    assert (await panel_ops.collect_journal(shell, 50)) == "log line\n"


async def test_enable_now_raises_on_nonzero_exit() -> None:
    shell = await _connected(
        FakeShell(
            responses={
                "systemctl enable --now brilliant-mqtt": RunResult(1, "", "Job failed\n"),
            }
        )
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.enable_now(shell)


async def test_collect_diagnostics_assembles_sections_and_tolerates_a_failing_probe() -> None:
    secret = "MQTT_PASSWORD=diagnostics-secret-canary"
    shell = await _connected(
        FakeShell(
            responses={
                "cat /proc/uptime": RunResult(0, "259200.5 100.0\n", secret),
                "free -k": RunResult(
                    0,
                    f"Mem: 131072 65536 32768 0 0 32768\n{secret}\n",
                    "",
                ),
                "df -Pk /var": RunResult(
                    0,
                    "Filesystem 1024-blocks Used Available Capacity Mounted on\n"
                    f"/dev/root 1000000 250000 750000 25% /var\n{secret}\n",
                    "",
                ),
                "journalctl -b -n 400 --no-pager": RunResult(
                    0,
                    f"bridge failed after timeout; {secret}\n",
                    "",
                ),
                f"journalctl -u {SERVICE_NAME} -n 200 --no-pager": RunResult(
                    0,
                    f"MQTT authentication failed; {secret}\n",
                    "",
                ),
                "iw dev wlan0 link": RunResult(
                    0,
                    f"Connected to 00:11:22:33:44:55\nSSID: {secret}\nsignal: -55 dBm\n",
                    "",
                ),
                "iw dev wlan0 get power_save": RunResult(
                    0,
                    f"Power save: on\n{secret}\n",
                    "",
                ),
                f"systemctl status {SERVICE_NAME} --no-pager | head -n 15": RunResult(
                    0,
                    f"Loaded: loaded (/secret; enabled)\nActive: active (running)\n{secret}\n",
                    secret,
                ),
            },
            run_errors={"connmanctl services | head -n 15": asyncssh.ConnectionLost(secret)},
        )
    )
    bundle = await panel_ops.collect_diagnostics(shell, lines=400)
    summary = json.loads(bundle)

    assert summary["schema_version"] == 1
    assert summary["journal_line_limit"] == 400
    probes = {probe["id"]: probe for probe in summary["probes"]}
    assert len(probes) == 10
    assert probes["uptime"]["uptime_seconds"] == 259200
    assert probes["memory"] == {
        "id": "memory",
        "outcome": "ok",
        "stderr_bytes": 0,
        "stderr_lines": 0,
        "stdout_bytes": 74,
        "stdout_lines": 2,
        "free_kib": 32768,
        "total_kib": 131072,
        "used_kib": 65536,
    }
    assert probes["var_filesystem"]["used_percent"] == 25
    assert probes["boot_events"]["categories"] == {
        "bridge_failure": 1,
        "timeout": 1,
    }
    assert probes["bridge_events"]["categories"] == {
        "bridge_failure": 1,
        "mqtt_authentication_failure": 1,
    }
    assert probes["wifi_link"]["wifi_state"] == "connected"
    assert probes["wifi_link"]["rssi_dbm"] == -55
    assert probes["wifi_power_save"]["power_save"] == "on"
    assert probes["bridge_status"]["active_state"] == "active"
    assert probes["bridge_status"]["enabled_state"] == "enabled"
    assert probes["connman_services"] == {
        "id": "connman_services",
        "outcome": "transport_error",
    }
    assert secret not in bundle
    assert "00:11:22:33:44:55" not in bundle
    assert "/secret" not in bundle
    assert "journalctl" not in bundle
    assert set(probes) == {
        "uptime",
        "memory",
        "var_filesystem",
        "boot_events",
        "bridge_events",
        "kernel_events",
        "wifi_link",
        "wifi_power_save",
        "connman_services",
        "bridge_status",
    }


async def test_collect_diagnostics_unit_depth_never_floors_to_zero() -> None:
    # lines//2 must stay ≥ 1 (journalctl -n 0 prints nothing).
    shell = await _connected(FakeShell())
    summary = json.loads(await panel_ops.collect_diagnostics(shell, lines=1))

    assert summary["journal_line_limit"] == 1
    assert f"journalctl -u {SERVICE_NAME} -n 1 --no-pager" in shell.commands


async def test_collect_diagnostics_bounds_counts_and_omits_malformed_content() -> None:
    secret = "API_TOKEN=malformed-diagnostics-secret"
    shell = await _connected(
        FakeShell(
            responses={
                "cat /proc/uptime": RunResult(
                    0,
                    f"{secret}\x00" * 20_000,
                    f"{secret}\n" * 20_000,
                )
            }
        )
    )

    bundle = await panel_ops.collect_diagnostics(shell)
    summary = json.loads(bundle)
    uptime = next(probe for probe in summary["probes"] if probe["id"] == "uptime")

    assert uptime["stdout_bytes"] == panel_ops.DIAGNOSTICS_COUNT_LIMIT
    assert uptime["stderr_bytes"] == panel_ops.DIAGNOSTICS_COUNT_LIMIT
    assert "uptime_seconds" not in uptime
    assert secret not in bundle


def test_diagnostic_events_scan_the_newest_bounded_complete_lines() -> None:
    old_event = "out of memory\n"
    padding = "neutral status\n" * (panel_ops._DIAGNOSTICS_PARSE_LIMIT // 8)
    newest_event = "MQTT authentication failed\n"

    summary = panel_ops._event_categories(old_event + padding + newest_event)

    assert summary == {
        "categories": {
            "bridge_failure": 1,
            "mqtt_authentication_failure": 1,
        }
    }


def test_diagnostic_events_do_not_classify_success_as_failure() -> None:
    summary = panel_ops._event_categories(
        "MQTT authentication succeeded\nTLS certificate loaded successfully\n"
    )

    assert summary == {}


async def test_reboot_treats_ssh_disconnect_as_success() -> None:
    # `reboot` tears down sshd; the mid-command asyncssh disconnect IS the success signal.
    shell = await _connected(
        FakeShell(run_errors={panel_ops.REBOOT_COMMAND: asyncssh.ConnectionLost("bye")})
    )
    await panel_ops.reboot(shell)  # must NOT raise
    assert panel_ops.REBOOT_COMMAND in shell.commands


async def test_reboot_tolerates_oserror_and_a_clean_return() -> None:
    dropped = await _connected(FakeShell(run_errors={panel_ops.REBOOT_COMMAND: OSError("reset")}))
    await panel_ops.reboot(dropped)  # OSError disconnect → success
    clean = await _connected(FakeShell())
    await panel_ops.reboot(clean)  # systemd answered 0 before dropping → success
    assert panel_ops.REBOOT_COMMAND in clean.commands


@pytest.mark.parametrize("status", [-1, 1, 125])
async def test_reboot_rejects_failed_command(status: int) -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.REBOOT_COMMAND: RunResult(status, "", "")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="reboot_failed"):
        await panel_ops.reboot(shell)


async def test_deploy_payload_builds_archive_off_loop_then_extracts_and_swaps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = tmp_path / "payload"
    app_file = payload / "app" / "brilliant_mqtt" / "__main__.py"
    vendor_file = payload / "vendor" / "dependency.py"
    app_file.parent.mkdir(parents=True)
    vendor_file.parent.mkdir()
    app_file.write_text("main = True\n")
    vendor_file.write_text("dependency = True\n")
    app_file.chmod(0o751)
    (payload / "VERSION").write_text("9.9.9")

    loop_thread = threading.get_ident()
    builder_threads: list[int] = []
    original_builder = panel_ops._build_payload_archive

    def tracking_builder(local_payload_dir: str) -> bytes:
        builder_threads.append(threading.get_ident())
        return original_builder(local_payload_dir)

    monkeypatch.setattr(panel_ops, "_build_payload_archive", tracking_builder)
    shell = await _connected(FakeShell())
    await panel_ops.deploy_payload(shell, str(payload), version="9.9.9")

    assert len(builder_threads) == 1
    assert all(thread != loop_thread for thread in builder_threads)
    assert shell.commands[0] == (
        "rm -rf /var/brilliant-mqtt.staging /var/brilliant-mqtt.staging.tar.gz"
    )
    assert shell.dir_uploads == []
    archive_path, archive_bytes, mode = shell.uploads[0]
    assert archive_path == "/var/brilliant-mqtt.staging.tar.gz"
    assert mode == 0o600
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        members = {member.name: member for member in archive.getmembers()}
        assert "./app/brilliant_mqtt/__main__.py" in members
        assert "./vendor/dependency.py" in members
        assert all(
            (member.uid, member.gid, member.uname, member.gname) == (0, 0, "root", "root")
            for member in members.values()
        )
        assert members["."].mode == 0o755
        assert members["./app/brilliant_mqtt/__main__.py"].mode == 0o755
        assert members["./vendor/dependency.py"].mode == 0o644
    assert shell.commands[1] == panel_ops._extract_payload_command(archive_bytes)
    assert len(shell.bridge_publications) == 1
    assert len(shell.uploads) == 1


def test_build_payload_archive_rejects_special_members(tmp_path: Path) -> None:
    payload = tmp_path / "payload"
    payload.mkdir()
    os.mkfifo(payload / "pipe")

    with pytest.raises(OSError, match="unsupported file type"):
        panel_ops._build_payload_archive(str(payload))


async def test_deploy_payload_failed_extraction_recovers_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = tmp_path / "payload"
    (payload / "app").mkdir(parents=True)
    (payload / "vendor").mkdir()
    (payload / "VERSION").write_text("9.9.9")
    archive = panel_ops._build_payload_archive(str(payload))
    monkeypatch.setattr(panel_ops, "_build_payload_archive", lambda _: archive)
    extract_command = panel_ops._extract_payload_command(archive)
    cleanup_command = "rm -rf /var/brilliant-mqtt.staging /var/brilliant-mqtt.staging.tar.gz"
    shell = await _connected(
        FakeShell(responses={extract_command: RunResult(2, "", "invalid archive\n")})
    )

    with pytest.raises(panel_ops.PanelOpError, match="exited 2"):
        await panel_ops.deploy_payload(shell, str(payload), version="9.9.9")

    assert shell.commands == [cleanup_command, extract_command]
    assert not shell.bridge_publications
    assert all(path != "/var/brilliant-mqtt/VERSION" for path, _, _ in shell.uploads)

    shell.responses[extract_command] = RunResult(0, "", "")
    await panel_ops.deploy_payload(shell, str(payload), version="9.9.9")

    assert shell.commands == [
        cleanup_command,
        extract_command,
        cleanup_command,
        extract_command,
        *shell.bridge_publications,
    ]
    assert len(shell.bridge_publications) == 1


async def test_deploy_payload_raises_and_skips_version_when_swap_fails(tmp_path: Path) -> None:
    payload = tmp_path / "payload"
    (payload / "app").mkdir(parents=True)
    (payload / "vendor").mkdir()
    (payload / "VERSION").write_text("9.9.9")

    class RefusePublication(FakeShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_BRIDGE_PUBLISH" in command:
                return RunResult(1, "", "private failure detail")
            return await super().run(command)

    shell = await _connected(RefusePublication())
    with pytest.raises(panel_ops.PanelOpError, match="^bridge_publication_failed$"):
        await panel_ops.deploy_payload(shell, str(payload), version="9.9.9")
    assert all(path != "/var/brilliant-mqtt/VERSION" for path, _, _ in shell.uploads)


async def test_uninstall_sequence_and_paths() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.uninstall(shell)
    assert shell.virtual_sliders_restored is True
    assert shell.commands == [
        "systemctl disable --now brilliant-mqtt",
        panel_ops._UNINSTALL_BRIDGE_STATE_COMMAND,
        "if [ -e /etc/brilliant-mqtt.env ]; then cat /etc/brilliant-mqtt.env; fi",
        "rm -f /etc/systemd/system/brilliant-mqtt.service /etc/brilliant-mqtt.env",
        "rm -rf /var/brilliant-mqtt /var/brilliant-mqtt.staging /var/brilliant-mqtt.staging.tar.gz",
        "systemctl daemon-reload",
    ]
    # Every absolute-path token references only the four owned path constants
    # (the staging sibling is derived from PANEL_VAR_DIR, so prefix-matches it).
    owned = (PANEL_VAR_DIR, PANEL_ENV_FILE, PANEL_UNIT_FILE, SERVICE_NAME)
    for command in shell.commands:
        for token in command.split():
            if token.startswith("/"):
                assert any(token.startswith(prefix) for prefix in owned), token


# ---------------------------------------------------------------------------
# Voice recipes
# ---------------------------------------------------------------------------

_FULL_VOICE_INSPECT = RunResult(
    0,
    "unit=1\nenv=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n",
    "",
)

_ABSENT_VOICE_INSPECT = RunResult(
    0,
    "unit=0\nenv=0\nenabled=0\nactive=0\npayload=0\n",
    "",
)


async def test_inspect_voice_parses_fully_installed() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.VOICE_INSPECT_COMMAND: _FULL_VOICE_INSPECT})
    )
    state = await panel_ops.inspect_voice(shell)
    assert state == panel_ops.VoicePanelState(
        unit_present=True,
        env_present=True,
        enabled=True,
        active=True,
        payload_present=True,
        payload_version="0.1.0",
    )


async def test_inspect_voice_parses_all_absent() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.VOICE_INSPECT_COMMAND: _ABSENT_VOICE_INSPECT})
    )
    state = await panel_ops.inspect_voice(shell)
    assert state == panel_ops.VoicePanelState(
        unit_present=False,
        env_present=False,
        enabled=False,
        active=False,
        payload_present=False,
        payload_version=None,
    )


def test_render_voice_env_default_values() -> None:
    env = panel_ops.render_voice_env(
        panel="office",
        name="Brilliant office",
        api_port=6053,
        wake_word="okay_nabu",
        ha_host="192.168.1.10",
        enable_aec=False,
    )
    assert env.splitlines() == [
        'BRILLIANT_PANEL="office"',
        'VOICE_NAME="Brilliant office"',
        "VOICE_API_PORT=6053",
        'VOICE_WAKE_WORD="okay_nabu"',
        'VOICE_HA_HOST="192.168.1.10"',
        "VOICE_ENABLE_AEC=0",
        "LOG_LEVEL=INFO",
    ]


def test_render_voice_env_enable_aec_true() -> None:
    env = panel_ops.render_voice_env(
        panel="office",
        name="Brilliant office",
        api_port=6053,
        wake_word="okay_nabu",
        ha_host="",
        enable_aec=True,
    )
    lines = {line.split("=", 1)[0]: line.split("=", 1)[1] for line in env.splitlines()}
    assert lines["VOICE_ENABLE_AEC"] == "1"


def test_render_voice_env_empty_ha_host() -> None:
    env = panel_ops.render_voice_env(
        panel="office",
        name="Brilliant office",
        api_port=6053,
        wake_word="okay_nabu",
        ha_host="",
        enable_aec=False,
    )
    lines = {line.split("=", 1)[0]: line.split("=", 1)[1] for line in env.splitlines()}
    assert lines["VOICE_HA_HOST"] == '""'


def test_render_voice_env_quotes_special_chars() -> None:
    env = panel_ops.render_voice_env(
        panel='office"main',
        name='My "Panel"',
        api_port=6053,
        wake_word="okay_nabu",
        ha_host="",
        enable_aec=False,
    )
    # The double-quote in panel/name must be escaped, not break the quoting.
    assert 'BRILLIANT_PANEL="office\\"main"' in env
    assert 'VOICE_NAME="My \\"Panel\\""' in env


# The expected voice swap command spelled out independently of the impl's path
# constants (so the assertion is independent of any accidental const change).
_EXPECTED_VOICE_SWAP = " && ".join(
    [
        "mkdir -p /var/brilliant-voice.staging",
        "tar xzf /var/brilliant-voice.staging.tar.gz"
        " -C /var/brilliant-voice.staging --strip-components=1",
        "rm -f /var/brilliant-voice.staging.tar.gz",
        "rm -rf /var/brilliant-voice.bak",
        "{ [ -e /var/brilliant-voice ] && "
        "mv /var/brilliant-voice /var/brilliant-voice.bak; true; }",
        "mv /var/brilliant-voice.staging /var/brilliant-voice",
        "rm -rf /var/brilliant-voice.bak",
    ]
)


_VOICE_ARCH_CHECK = '[ "$(uname -m)" = armv7l ]'


async def test_deploy_voice_payload_uploads_tarball_then_swaps() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_voice_payload(shell, "/local/voice.tar.gz", version="0.1.0")
    # 0. The armv7l-only payload is refused on any other architecture first.
    assert shell.commands[0] == _VOICE_ARCH_CHECK
    # 1. Staging clear runs next.
    assert shell.commands[1] == (
        "rm -rf /var/brilliant-voice.staging /var/brilliant-voice.staging.tar.gz"
    )
    # 2. Tarball uploaded via put_file (not put_dir).
    assert shell.file_uploads == [
        ("/local/voice.tar.gz", "/var/brilliant-voice.staging.tar.gz", 0o644)
    ]
    # 3. Swap command ran.
    assert _EXPECTED_VOICE_SWAP in shell.commands
    # 4. VERSION file written.
    assert (PANEL_VOICE_VERSION_FILE, b"0.1.0", 0o644) in shell.uploads


async def test_deploy_voice_payload_refuses_non_armv7l_before_touching_panel() -> None:
    """Issue #155: the voice satellite payload ships armv7l native code only."""
    shell = await _connected(FakeShell(responses={_VOICE_ARCH_CHECK: RunResult(1, "", "")}))
    with pytest.raises(panel_ops.PanelOpError, match="armv7l-only"):
        await panel_ops.deploy_voice_payload(shell, "/local/voice.tar.gz", version="0.1.0")
    assert shell.commands == [_VOICE_ARCH_CHECK]
    assert shell.file_uploads == []
    assert shell.uploads == []


@pytest.mark.parametrize("operation", ["config", "enable", "restart"])
@pytest.mark.parametrize("exit_status", [1, 127])
async def test_voice_mutation_refuses_unsupported_architecture(
    operation: str, exit_status: int
) -> None:
    shell = await _connected(
        FakeShell(responses={_VOICE_ARCH_CHECK: RunResult(exit_status, "", "")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="armv7l-only"):
        if operation == "config":
            await panel_ops.ensure_voice_config(shell, "ENVDATA")
        elif operation == "enable":
            await panel_ops.enable_voice(shell)
        else:
            await panel_ops.restart_voice(shell)
    assert shell.commands == [_VOICE_ARCH_CHECK]
    assert shell.uploads == []
    assert shell.file_uploads == []


async def test_voice_inspection_and_removal_allowed_on_unsupported_architecture() -> None:
    shell = await _connected(FakeShell(responses={_VOICE_ARCH_CHECK: RunResult(1, "", "")}))
    await panel_ops.inspect_voice(shell)
    await panel_ops.uninstall_voice(shell)
    assert _VOICE_ARCH_CHECK not in shell.commands
    assert f"systemctl disable --now {VOICE_SERVICE_NAME} 2>/dev/null || true" in shell.commands


async def test_deploy_voice_payload_skips_version_when_swap_fails() -> None:
    shell = await _connected(
        FakeShell(responses={_EXPECTED_VOICE_SWAP: RunResult(1, "", "mv failed\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.deploy_voice_payload(shell, "/local/voice.tar.gz", version="0.1.0")
    # VERSION must not be stamped after a failed swap.
    assert shell.uploads == []


async def test_ensure_voice_config_writes_unit_env_and_reloads() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.ensure_voice_config(shell, env_content="ENVDATA")
    assert shell.commands[0] == _VOICE_ARCH_CHECK
    # mkdir and cp unit commands precede the daemon-reload.
    assert shell.commands[1] == f"mkdir -p {PANEL_VOICE_STAGED_DIR}"
    assert shell.commands[2] == (
        f"cp {PANEL_VOICE_VAR_DIR}/{VOICE_SERVICE_NAME}.service {PANEL_VOICE_UNIT_FILE}"
    )
    assert shell.commands[-1] == "systemctl daemon-reload"
    # env written to /etc (0600) and staged copy (0600).
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        (PANEL_VOICE_ENV_FILE, 0o600),
        (f"{PANEL_VOICE_STAGED_DIR}/{VOICE_SERVICE_NAME}.env", 0o600),
    ]
    # Both copies carry the same content.
    for _path, data, _mode in shell.uploads:
        assert data == b"ENVDATA"


async def test_ensure_voice_config_raises_when_mkdir_fails() -> None:
    shell = await _connected(
        FakeShell(responses={f"mkdir -p {PANEL_VOICE_STAGED_DIR}": RunResult(1, "", "denied\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.ensure_voice_config(shell, env_content="ENVDATA")
    assert shell.uploads == []


async def test_enable_voice_issues_systemctl_enable() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.enable_voice(shell)
    assert f"systemctl enable --now {VOICE_SERVICE_NAME}" in shell.commands


async def test_restart_voice_issues_systemctl_restart() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.restart_voice(shell)
    assert f"systemctl restart {VOICE_SERVICE_NAME}" in shell.commands


async def test_uninstall_voice_sequence_and_paths() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.uninstall_voice(shell)
    assert shell.commands == [
        f"systemctl disable --now {VOICE_SERVICE_NAME} 2>/dev/null || true",
        f"rm -f {PANEL_VOICE_UNIT_FILE} {PANEL_VOICE_ENV_FILE}",
        f"rm -rf {PANEL_VOICE_VAR_DIR}"
        " /var/brilliant-voice.staging /var/brilliant-voice.staging.tar.gz",
        "systemctl daemon-reload",
    ]


# ---------------------------------------------------------------------------
# HA mirror recipes
# ---------------------------------------------------------------------------

_FULL_HA_MIRROR_INSPECT = RunResult(
    0,
    "unit=1\nenv=1\nenabled=1\nactive=1\nsenv=1\npayload=1\n",
    "",
)

_ABSENT_HA_MIRROR_INSPECT = RunResult(
    0,
    "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=0\n",
    "",
)


async def test_inspect_ha_mirror_parses_fully_installed() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.HA_MIRROR_INSPECT_COMMAND: _FULL_HA_MIRROR_INSPECT})
    )
    state = await panel_ops.inspect_ha_mirror(shell)
    assert state == panel_ops.HaMirrorState(
        unit_present=True,
        env_present=True,
        enabled=True,
        active=True,
        staged_env_present=True,
        payload_present=True,
    )


async def test_inspect_ha_mirror_parses_all_absent() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.HA_MIRROR_INSPECT_COMMAND: _ABSENT_HA_MIRROR_INSPECT})
    )
    state = await panel_ops.inspect_ha_mirror(shell)
    assert state == panel_ops.HaMirrorState(
        unit_present=False,
        env_present=False,
        enabled=False,
        active=False,
        staged_env_present=False,
        payload_present=False,
    )


@pytest.mark.parametrize(
    "result",
    [
        RunResult(1, _ABSENT_HA_MIRROR_INSPECT.stdout, "probe failed"),
        RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\n", ""),
        RunResult(
            0,
            "unit=0\nunit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=0\n",
            "",
        ),
        RunResult(
            0,
            "unit=yes\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=0\n",
            "",
        ),
        RunResult(
            0,
            "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=0\nunknown=0\n",
            "",
        ),
        RunResult(
            0,
            "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npay",
            "",
        ),
    ],
    ids=["nonzero", "missing", "duplicate", "malformed", "unknown", "truncated"],
)
async def test_inspect_ha_mirror_rejects_ambiguous_proof(result: RunResult) -> None:
    shell = await _connected(FakeShell(responses={panel_ops.HA_MIRROR_INSPECT_COMMAND: result}))
    with pytest.raises(panel_ops.PanelOpError):
        await panel_ops.inspect_ha_mirror(shell)


def test_ha_mirror_inspect_command_checks_main_entrypoint() -> None:
    assert (
        f"{PANEL_HA_MIRROR_APP_DIR}/brilliant_ha_mirror/__main__.py"
        in panel_ops.HA_MIRROR_INSPECT_COMMAND
    )
    assert f"test -f {PANEL_HA_MIRROR_ENV_FILE}" in panel_ops.HA_MIRROR_INSPECT_COMMAND
    assert (
        f"{PANEL_HA_MIRROR_STAGED_DIR}/{HA_MIRROR_SERVICE_NAME}.env"
        in panel_ops.HA_MIRROR_INSPECT_COMMAND
    )


@pytest.mark.parametrize(("enabled", "expected"), [(False, "0"), (True, "1")])
def test_render_env_exposes_only_scene_bridge_toggle_to_panel(enabled: bool, expected: str) -> None:
    secret_action = "scene.private_action"
    secret_label = "private-label"
    env = panel_ops.render_env(
        panel="office",
        mesh_priority=1,
        mqtt_host="broker",
        mqtt_port=1883,
        mqtt_username="user",
        mqtt_password="password",
        scene_bridge_enabled=enabled,
    )
    assert panel_ops.parse_env(env)["SCENE_BRIDGE_ENABLED"] == expected
    for forbidden in (
        "HA_CONTROL_LABEL",
        "ROOM_OVERRIDES",
        "SCENE_ACTIONS",
        "HA_TOKEN",
        "HA_WS_URL",
        secret_action,
        secret_label,
    ):
        assert forbidden not in env


def test_render_ha_mirror_env_quotes_complete_contract() -> None:
    env = panel_ops.render_ha_mirror_env(
        panel='office"main',
        ha_ws_url="ws://homeassistant.local:8123/api/websocket",
        ha_token='secret"token',
        mirror_label="brilliant",
        leader_priority=7,
        mqtt_host="192.168.1.250",
        mqtt_port=1883,
        mqtt_username="brilliant",
        mqtt_password='p#a"ss',
    )
    assert env.splitlines() == [
        'PANEL="office\\"main"',
        'HA_WS_URL="ws://homeassistant.local:8123/api/websocket"',
        'HA_TOKEN="secret\\"token"',
        'MIRROR_LABEL="brilliant"',
        'LEADER_PRIORITY="7"',
        'MQTT_HOST="192.168.1.250"',
        'MQTT_PORT="1883"',
        'MQTT_USERNAME="brilliant"',
        'MQTT_PASSWORD="p#a\\"ss"',
        "LOG_LEVEL=INFO",
    ]


_EXPECTED_HA_MIRROR_SWAP = " && ".join(
    [
        "mkdir -p /var/brilliant-ha-mirror",
        "rm -rf /var/brilliant-ha-mirror/app.bak",
        "{ [ -e /var/brilliant-ha-mirror/app ] && "
        "mv /var/brilliant-ha-mirror/app /var/brilliant-ha-mirror/app.bak; true; }",
        "mv /var/brilliant-ha-mirror/app.staging /var/brilliant-ha-mirror/app",
        "rm -rf /var/brilliant-ha-mirror/app.bak",
    ]
)


async def test_deploy_ha_mirror_uploads_tree_then_swaps() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_ha_mirror(shell, "/local/ha_mirror")
    assert shell.commands[0] == "rm -rf /var/brilliant-ha-mirror/app.staging"
    assert shell.dir_uploads == [("/local/ha_mirror", "/var/brilliant-ha-mirror/app.staging")]
    assert _EXPECTED_HA_MIRROR_SWAP in shell.commands


async def test_deploy_ha_mirror_failed_upload_does_not_swap() -> None:
    shell = await _connected(FakeShell(put_dir_error=OSError("transfer aborted")))
    with pytest.raises(OSError, match="transfer aborted"):
        await panel_ops.deploy_ha_mirror(shell, "/local/ha_mirror")
    assert shell.commands == ["rm -rf /var/brilliant-ha-mirror/app.staging"]
    assert shell.dir_uploads == []


async def test_ensure_ha_mirror_config_writes_secret_env_0600() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.ensure_ha_mirror_config(shell, "UNIT_CONTENT", "ENV_CONTENT")
    assert shell.commands[0] == f"mkdir -p {PANEL_HA_MIRROR_STAGED_DIR}"
    assert shell.commands[-1] == "systemctl daemon-reload"
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        (PANEL_HA_MIRROR_UNIT_FILE, 0o644),
        (PANEL_HA_MIRROR_ENV_FILE, 0o600),
        (f"{PANEL_HA_MIRROR_STAGED_DIR}/{HA_MIRROR_SERVICE_NAME}.env", 0o600),
    ]
    assert shell.uploads[0][1] == b"UNIT_CONTENT"
    assert shell.uploads[1][1] == b"ENV_CONTENT"
    assert shell.uploads[2][1] == b"ENV_CONTENT"


async def test_enable_ha_mirror_issues_systemctl_enable() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.enable_ha_mirror(shell)
    assert f"systemctl enable --now {HA_MIRROR_SERVICE_NAME}" in shell.commands


async def test_uninstall_ha_mirror_sequence_and_paths() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.uninstall_ha_mirror(shell)
    assert shell.commands == [
        f"systemctl disable --now {HA_MIRROR_SERVICE_NAME} 2>/dev/null || true",
        f"rm -f {PANEL_HA_MIRROR_UNIT_FILE} {PANEL_HA_MIRROR_ENV_FILE}",
        f"rm -rf {PANEL_HA_MIRROR_VAR_DIR}",
        "systemctl daemon-reload",
    ]


# ---------------------------------------------------------------------------
# Wi-Fi watchdog recipes
# ---------------------------------------------------------------------------

_FULL_WATCHDOG_INSPECT = RunResult(
    0,
    "unit=1\nenabled=1\nactive=1\npayload=1\n",
    "",
)

_ABSENT_WATCHDOG_INSPECT = RunResult(
    0,
    "unit=0\nenabled=0\nactive=0\npayload=0\n",
    "",
)


async def test_inspect_wifi_watchdog_parses_fully_installed() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: _FULL_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_wifi_watchdog(shell)
    assert state == panel_ops.WifiWatchdogState(
        unit_present=True,
        enabled=True,
        active=True,
        payload_present=True,
    )


async def test_inspect_wifi_watchdog_parses_all_absent() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: _ABSENT_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_wifi_watchdog(shell)
    assert state == panel_ops.WifiWatchdogState(
        unit_present=False,
        enabled=False,
        active=False,
        payload_present=False,
    )


def test_wifi_watchdog_inspect_command_checks_run_py_entrypoint() -> None:
    """Probe checks the actual run.py entrypoint — not just the directory."""
    assert (
        f"{PANEL_WIFI_WATCHDOG_DIR}/brilliant_wifi_watchdog/run.py"
        in panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND
    )


def test_wifi_watchdog_inspect_command_reads_version_marker() -> None:
    """Probe also reads the deployed release marker so a relay can converge it."""
    assert (
        f"cat {PANEL_WIFI_WATCHDOG_DIR}/VERSION 2>/dev/null || true"
        in panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND
    )


async def test_inspect_wifi_watchdog_parses_version_marker() -> None:
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: RunResult(
                    0, "unit=1\nenabled=1\nactive=1\npayload=1\n0.10.1\n", ""
                )
            }
        )
    )
    state = await panel_ops.inspect_wifi_watchdog(shell)
    assert state.payload_present is True
    assert state.version == "0.10.1"


async def test_inspect_wifi_watchdog_version_is_none_for_legacy_install() -> None:
    """A pre-marker install (code present, no VERSION file) reports version=None."""
    shell = await _connected(
        FakeShell(responses={panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: _FULL_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_wifi_watchdog(shell)
    assert state.version is None


async def test_restart_wifi_watchdog_issues_systemctl_restart() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.restart_wifi_watchdog(shell)
    assert shell.commands == ["systemctl restart brilliant-wifi-watchdog"]


# The expected watchdog swap command spelled out independently of the impl's path
# constants (so the assertion is independent of any accidental const change).
_EXPECTED_WATCHDOG_SWAP = " && ".join(
    [
        "mkdir -p /var/brilliant-mqtt",
        "rm -rf /var/brilliant-mqtt/wifi_watchdog.bak",
        "{ [ -e /var/brilliant-mqtt/wifi_watchdog ] && "
        "mv /var/brilliant-mqtt/wifi_watchdog /var/brilliant-mqtt/wifi_watchdog.bak; true; }",
        "mv /var/brilliant-mqtt/wifi_watchdog.staging /var/brilliant-mqtt/wifi_watchdog",
        "rm -rf /var/brilliant-mqtt/wifi_watchdog.bak",
    ]
)


async def test_deploy_wifi_watchdog_uploads_tree_then_swaps(
    wifi_watchdog_tree: Path,
) -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_wifi_watchdog(shell, str(wifi_watchdog_tree), "0.10.1")
    assert shell.commands[0] == (
        "rm -rf /var/brilliant-mqtt/wifi_watchdog.staging "
        "/var/brilliant-mqtt/wifi_watchdog.staging.tar.gz"
    )
    # ONE streamed tarball upload (not a per-file recursive put) — the fix for
    # the marginal-link stall that left the process stale while the marker read
    # converged.
    assert shell.dir_uploads == []
    assert shell.uploads[0][0] == "/var/brilliant-mqtt/wifi_watchdog.staging.tar.gz"
    assert shell.uploads[0][2] == 0o600
    assert any(
        c.startswith("mkdir -p /var/brilliant-mqtt/wifi_watchdog.staging && tar xzf")
        for c in shell.commands
    )
    assert _EXPECTED_WATCHDOG_SWAP in shell.commands
    # The VERSION marker lands only after the swap, so it always describes the
    # tree that is actually live.
    assert shell.uploads[-1] == (
        "/var/brilliant-mqtt/wifi_watchdog/VERSION",
        b"0.10.1",
        0o644,
    )


@pytest.fixture
def wifi_watchdog_tree(tmp_path: Path) -> Path:
    """A minimal real tree: the deploy tars it in memory off-loop."""
    (tmp_path / "VERSION").write_text("0.10.1")
    (tmp_path / "app").mkdir()
    (tmp_path / "vendor").mkdir()
    tree = tmp_path / "wifi_watchdog"
    package = tree / "brilliant_wifi_watchdog"
    package.mkdir(parents=True)
    (package / "run.py").write_text("# watchdog\n")
    return tree


@pytest.fixture
def bus_watchdog_tree(tmp_path: Path) -> Path:
    (tmp_path / "VERSION").write_text("0.10.1")
    (tmp_path / "app").mkdir()
    (tmp_path / "vendor").mkdir()
    tree = tmp_path / "bus_watchdog"
    package = tree / "brilliant_bus_watchdog"
    package.mkdir(parents=True)
    (package / "run.py").write_text("# watchdog\n")
    return tree


async def test_deploy_wifi_watchdog_failed_upload_records_no_destructive_swap(
    wifi_watchdog_tree: Path,
) -> None:
    """A failed tarball upload must not trigger the swap — no partial-replace."""
    shell = await _connected(FakeShell(put_bytes_error=OSError("transfer aborted")))
    with pytest.raises(OSError, match="transfer aborted"):
        await panel_ops.deploy_wifi_watchdog(shell, str(wifi_watchdog_tree), "0.10.1")
    assert shell.commands == [
        "rm -rf /var/brilliant-mqtt/wifi_watchdog.staging "
        "/var/brilliant-mqtt/wifi_watchdog.staging.tar.gz"
    ]
    assert shell.uploads == []
    assert shell.dir_uploads == []


async def test_deploy_wifi_watchdog_raises_when_swap_fails(
    wifi_watchdog_tree: Path,
) -> None:
    shell = await _connected(
        FakeShell(responses={_EXPECTED_WATCHDOG_SWAP: RunResult(1, "", "mv failed\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.deploy_wifi_watchdog(shell, str(wifi_watchdog_tree), "0.10.1")
    # A failed swap never stamps the marker — the marker means "this tree is live".
    assert [u[0] for u in shell.uploads] == ["/var/brilliant-mqtt/wifi_watchdog.staging.tar.gz"]


async def test_deploy_wifi_watchdog_writes_version_marker_after_swap(
    wifi_watchdog_tree: Path,
) -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_wifi_watchdog(shell, str(wifi_watchdog_tree), "0.10.1")
    assert shell.uploads[0][0] == "/var/brilliant-mqtt/wifi_watchdog.staging.tar.gz"
    assert shell.uploads[-1] == (
        "/var/brilliant-mqtt/wifi_watchdog/VERSION",
        b"0.10.1",
        0o644,
    )
    assert shell.commands[-1] == _EXPECTED_WATCHDOG_SWAP


async def test_ensure_wifi_watchdog_unit_writes_etc_and_staged_then_reloads() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.ensure_wifi_watchdog_unit(shell, "UNIT_CONTENT")
    # mkdir runs first, daemon-reload last.
    assert shell.commands[0] == f"mkdir -p {PANEL_WIFI_WATCHDOG_DIR}"
    assert shell.commands[-1] == "systemctl daemon-reload"
    # Unit written to /etc (0644) and a staged copy under PANEL_WIFI_WATCHDOG_DIR (0644).
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        (PANEL_WIFI_WATCHDOG_UNIT_FILE, 0o644),
        (f"{PANEL_WIFI_WATCHDOG_DIR}/{WIFI_WATCHDOG_SERVICE_NAME}.service", 0o644),
    ]
    for _path, data, _mode in shell.uploads:
        assert data == b"UNIT_CONTENT"


async def test_ensure_wifi_watchdog_unit_raises_when_mkdir_fails() -> None:
    shell = await _connected(
        FakeShell(responses={f"mkdir -p {PANEL_WIFI_WATCHDOG_DIR}": RunResult(1, "", "denied\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.ensure_wifi_watchdog_unit(shell, "UNIT_CONTENT")
    assert shell.uploads == []


async def test_enable_wifi_watchdog_issues_systemctl_enable() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.enable_wifi_watchdog(shell)
    assert f"systemctl enable --now {WIFI_WATCHDOG_SERVICE_NAME}" in shell.commands


async def test_uninstall_wifi_watchdog_sequence_and_paths() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.uninstall_wifi_watchdog(shell)
    assert shell.commands == [
        f"systemctl disable --now {WIFI_WATCHDOG_SERVICE_NAME} 2>/dev/null || true",
        f"rm -f {PANEL_WIFI_WATCHDOG_UNIT_FILE}",
        "rm -rf /var/brilliant-mqtt/wifi_watchdog /var/brilliant-mqtt/wifi_watchdog.staging",
        "rm -f /var/brilliant-mqtt/wifi-watchdog.log /var/brilliant-mqtt/wifi-watchdog.state",
        "systemctl daemon-reload",
    ]
    # Uninstall must never rm the bridge's PANEL_VAR_DIR itself.
    for cmd in shell.commands:
        tokens = cmd.split()
        assert PANEL_VAR_DIR not in tokens, f"Command removes PANEL_VAR_DIR itself: {cmd!r}"


async def test_fake_shell_put_file_records_call() -> None:
    """put_file records (local_path, remote_path, mode) and requires connect."""
    shell = FakeShell()
    with pytest.raises(RuntimeError, match="not connected"):
        await shell.put_file("/local/x.tar.gz", "/remote/x.tar.gz", 0o644)
    await shell.connect()
    await shell.put_file("/local/x.tar.gz", "/remote/x.tar.gz", 0o644)
    assert shell.file_uploads == [("/local/x.tar.gz", "/remote/x.tar.gz", 0o644)]


# ---------------------------------------------------------------------------
# Bus-health watchdog recipes
# ---------------------------------------------------------------------------

_FULL_BUS_WATCHDOG_INSPECT = RunResult(
    0,
    "unit=1\nenabled=1\nactive=1\npayload=1\n",
    "",
)

_ABSENT_BUS_WATCHDOG_INSPECT = RunResult(
    0,
    "unit=0\nenabled=0\nactive=0\npayload=0\n",
    "",
)


async def test_inspect_bus_watchdog_parses_fully_installed() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: _FULL_BUS_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_bus_watchdog(shell)
    assert state == panel_ops.BusWatchdogState(
        unit_present=True,
        enabled=True,
        active=True,
        payload_present=True,
    )


async def test_inspect_bus_watchdog_parses_all_absent() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: _ABSENT_BUS_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_bus_watchdog(shell)
    assert state == panel_ops.BusWatchdogState(
        unit_present=False,
        enabled=False,
        active=False,
        payload_present=False,
    )


def test_bus_watchdog_inspect_command_checks_run_py_entrypoint() -> None:
    """Probe checks the actual run.py entrypoint — not just the directory."""
    assert (
        f"{PANEL_BUS_WATCHDOG_DIR}/brilliant_bus_watchdog/run.py"
        in panel_ops.BUS_WATCHDOG_INSPECT_COMMAND
    )


def test_bus_watchdog_inspect_command_reads_version_marker() -> None:
    assert (
        f"cat {PANEL_BUS_WATCHDOG_DIR}/VERSION 2>/dev/null || true"
        in panel_ops.BUS_WATCHDOG_INSPECT_COMMAND
    )


async def test_inspect_bus_watchdog_parses_version_marker() -> None:
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: RunResult(
                    0, "unit=1\nenabled=1\nactive=1\npayload=1\n0.10.1\n", ""
                )
            }
        )
    )
    state = await panel_ops.inspect_bus_watchdog(shell)
    assert state.payload_present is True
    assert state.version == "0.10.1"


async def test_inspect_bus_watchdog_version_is_none_for_legacy_install() -> None:
    shell = await _connected(
        FakeShell(responses={panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: _FULL_BUS_WATCHDOG_INSPECT})
    )
    state = await panel_ops.inspect_bus_watchdog(shell)
    assert state.version is None


async def test_restart_bus_watchdog_issues_systemctl_restart() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.restart_bus_watchdog(shell)
    assert shell.commands == ["systemctl restart brilliant-bus-watchdog"]


# The expected bus watchdog swap command spelled out independently of the impl's path
# constants (so the assertion is independent of any accidental const change).
_EXPECTED_BUS_WATCHDOG_SWAP = " && ".join(
    [
        "mkdir -p /var/brilliant-mqtt",
        "rm -rf /var/brilliant-mqtt/bus_watchdog.bak",
        "{ [ -e /var/brilliant-mqtt/bus_watchdog ] && "
        "mv /var/brilliant-mqtt/bus_watchdog /var/brilliant-mqtt/bus_watchdog.bak; true; }",
        "mv /var/brilliant-mqtt/bus_watchdog.staging /var/brilliant-mqtt/bus_watchdog",
        "rm -rf /var/brilliant-mqtt/bus_watchdog.bak",
    ]
)


async def test_deploy_bus_watchdog_uploads_tree_then_swaps(
    bus_watchdog_tree: Path,
) -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_bus_watchdog(shell, str(bus_watchdog_tree), "0.10.1")
    assert shell.commands[0] == (
        "rm -rf /var/brilliant-mqtt/bus_watchdog.staging "
        "/var/brilliant-mqtt/bus_watchdog.staging.tar.gz"
    )
    assert shell.dir_uploads == []
    assert shell.uploads[0][0] == "/var/brilliant-mqtt/bus_watchdog.staging.tar.gz"
    assert any(
        c.startswith("mkdir -p /var/brilliant-mqtt/bus_watchdog.staging && tar xzf")
        for c in shell.commands
    )
    assert _EXPECTED_BUS_WATCHDOG_SWAP in shell.commands
    assert shell.uploads[-1] == (
        "/var/brilliant-mqtt/bus_watchdog/VERSION",
        b"0.10.1",
        0o644,
    )


async def test_deploy_bus_watchdog_failed_upload_records_no_destructive_swap(
    bus_watchdog_tree: Path,
) -> None:
    """A failed tarball upload must not trigger the swap — no partial-replace."""
    shell = await _connected(FakeShell(put_bytes_error=OSError("transfer aborted")))
    with pytest.raises(OSError, match="transfer aborted"):
        await panel_ops.deploy_bus_watchdog(shell, str(bus_watchdog_tree), "0.10.1")
    assert shell.commands == [
        "rm -rf /var/brilliant-mqtt/bus_watchdog.staging "
        "/var/brilliant-mqtt/bus_watchdog.staging.tar.gz"
    ]
    assert shell.uploads == []
    assert shell.dir_uploads == []


async def test_deploy_bus_watchdog_raises_when_swap_fails(
    bus_watchdog_tree: Path,
) -> None:
    shell = await _connected(
        FakeShell(responses={_EXPECTED_BUS_WATCHDOG_SWAP: RunResult(1, "", "mv failed\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.deploy_bus_watchdog(shell, str(bus_watchdog_tree), "0.10.1")
    # Only the tarball upload happened; the VERSION stamp must not follow a
    # failed swap.
    assert [u[0] for u in shell.uploads] == ["/var/brilliant-mqtt/bus_watchdog.staging.tar.gz"]


async def test_deploy_bus_watchdog_writes_version_marker_after_swap(
    bus_watchdog_tree: Path,
) -> None:
    shell = await _connected(FakeShell())
    await panel_ops.deploy_bus_watchdog(shell, str(bus_watchdog_tree), "0.10.1")
    assert shell.uploads[0][0] == "/var/brilliant-mqtt/bus_watchdog.staging.tar.gz"
    assert shell.uploads[-1] == (
        "/var/brilliant-mqtt/bus_watchdog/VERSION",
        b"0.10.1",
        0o644,
    )
    assert shell.commands[-1] == _EXPECTED_BUS_WATCHDOG_SWAP


async def test_ensure_bus_watchdog_unit_writes_etc_and_staged_then_reloads() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.ensure_bus_watchdog_unit(shell, "UNIT_CONTENT")
    # mkdir runs first, daemon-reload last.
    assert shell.commands[0] == f"mkdir -p {PANEL_BUS_WATCHDOG_DIR}"
    assert shell.commands[-1] == "systemctl daemon-reload"
    # Unit written to /etc (0644) and a staged copy under PANEL_BUS_WATCHDOG_DIR (0644).
    assert [(path, mode) for (path, _data, mode) in shell.uploads] == [
        (PANEL_BUS_WATCHDOG_UNIT_FILE, 0o644),
        (f"{PANEL_BUS_WATCHDOG_DIR}/{BUS_WATCHDOG_SERVICE_NAME}.service", 0o644),
    ]
    for _path, data, _mode in shell.uploads:
        assert data == b"UNIT_CONTENT"


async def test_ensure_bus_watchdog_unit_raises_when_mkdir_fails() -> None:
    shell = await _connected(
        FakeShell(responses={f"mkdir -p {PANEL_BUS_WATCHDOG_DIR}": RunResult(1, "", "denied\n")})
    )
    with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
        await panel_ops.ensure_bus_watchdog_unit(shell, "UNIT_CONTENT")
    assert shell.uploads == []


async def test_enable_bus_watchdog_issues_systemctl_enable() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.enable_bus_watchdog(shell)
    assert f"systemctl enable --now {BUS_WATCHDOG_SERVICE_NAME}" in shell.commands


async def test_uninstall_bus_watchdog_sequence_and_paths() -> None:
    shell = await _connected(FakeShell())
    await panel_ops.uninstall_bus_watchdog(shell)
    assert shell.commands == [
        f"systemctl disable --now {BUS_WATCHDOG_SERVICE_NAME} 2>/dev/null || true",
        f"rm -f {PANEL_BUS_WATCHDOG_UNIT_FILE}",
        "rm -rf /var/brilliant-mqtt/bus_watchdog /var/brilliant-mqtt/bus_watchdog.staging",
        "rm -f /var/brilliant-mqtt/bus-watchdog.log /var/brilliant-mqtt/bus-watchdog.state",
        "systemctl daemon-reload",
    ]
    # Uninstall must never rm the bridge's PANEL_VAR_DIR itself.
    for cmd in shell.commands:
        tokens = cmd.split()
        assert PANEL_VAR_DIR not in tokens, f"Command removes PANEL_VAR_DIR itself: {cmd!r}"


# ---------------------------------------------------------------------------
# Fleet staged-release operations
# ---------------------------------------------------------------------------

_TRANSACTION_ID = UUID("12345678-1234-4abc-8def-1234567890ab")
_PRIOR_RELEASE = "/var/brilliant-mqtt/releases/0.5.7--aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
_CANDIDATE_RELEASE = "/var/brilliant-mqtt/releases/0.6.0--1234567812344abc8def1234567890ab"
_CORE_COMPONENTS = (
    COMPONENT_BRIDGE,
    COMPONENT_WIFI_WATCHDOG,
    COMPONENT_BUS_WATCHDOG,
)


def _encoded_file(content: bytes | None, mode: int | None) -> RunResult:
    value = {
        "content": (None if content is None else base64.b64encode(content).decode("ascii")),
        "mode": mode,
        "present": content is not None,
    }
    return RunResult(0, json.dumps(value, sort_keys=True, separators=(",", ":")), "")


def _snapshot_responses(
    *,
    layout: str = "release_link",
    target: str | None = _PRIOR_RELEASE,
    env: bytes | None = b"MQTT_PASSWORD=snapshot-secret\n",
    version: bytes | None = b"0.5.7",
    bridge_unit: bytes | None = b"bridge-unit",
    wifi_unit: bytes | None = b"wifi-unit",
    bus_unit: bytes | None = b"bus-unit",
    bridge_state: tuple[bool, bool] = (True, True),
    wifi_state: tuple[bool, bool] = (True, True),
    bus_state: tuple[bool, bool] = (True, True),
    samples: dict[str, list[str]] | None = None,
) -> dict[str, RunResult]:
    def steady(active: bool) -> list[str]:
        return ["active|running|0", "active|running|0"] if active else ["inactive|dead|0"] * 2

    states = {
        COMPONENT_BRIDGE: bridge_state,
        COMPONENT_WIFI_WATCHDOG: wifi_state,
        COMPONENT_BUS_WATCHDOG: bus_state,
    }
    layout_value = {
        "active_release_target": target,
        "enabled": {component: state[0] for component, state in states.items()},
        "layout": layout,
        "samples": {component: steady(state[1]) for component, state in states.items()}
        | (samples or {}),
    }
    return {
        panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(
            0,
            json.dumps(layout_value, sort_keys=True, separators=(",", ":")),
            "",
        ),
        panel_ops.SNAPSHOT_FILE_COMMANDS["environment"]: _encoded_file(
            env, None if env is None else 0o600
        ),
        panel_ops.SNAPSHOT_FILE_COMMANDS["version"]: _encoded_file(
            version, None if version is None else 0o644
        ),
        panel_ops.SNAPSHOT_FILE_COMMANDS["bridge_unit"]: _encoded_file(
            bridge_unit, None if bridge_unit is None else 0o644
        ),
        panel_ops.SNAPSHOT_FILE_COMMANDS["wifi_unit"]: _encoded_file(
            wifi_unit, None if wifi_unit is None else 0o644
        ),
        panel_ops.SNAPSHOT_FILE_COMMANDS["bus_unit"]: _encoded_file(
            bus_unit, None if bus_unit is None else 0o644
        ),
    }


def _exception_graph(root: BaseException) -> list[BaseException]:
    found: list[BaseException] = []
    pending = [root]
    seen: set[int] = set()
    while pending:
        error = pending.pop()
        if id(error) in seen:
            continue
        seen.add(id(error))
        found.append(error)
        if error.__context__ is not None:
            pending.append(error.__context__)
        if error.__cause__ is not None:
            pending.append(error.__cause__)
        pending.extend(argument for argument in error.args if isinstance(argument, BaseException))
    return found


def _staged(
    selected_components: tuple[str, ...] = _CORE_COMPONENTS,
) -> panel_ops.StagedRelease:
    return panel_ops.StagedRelease(
        version="0.6.0",
        transaction_id=_TRANSACTION_ID,
        release_target=_CANDIDATE_RELEASE,
        selected_components=selected_components,
    )


def _file(content: bytes | None, mode: int | None) -> panel_ops.FileSnapshot:
    return panel_ops.FileSnapshot(content=content, mode=mode)


def _service(
    content: bytes | None,
    *,
    enabled: bool,
    active: bool,
) -> panel_ops.ServiceSnapshot:
    return panel_ops.ServiceSnapshot(
        unit_file=_file(content, None if content is None else 0o644),
        enabled=enabled,
        active=active,
    )


def _release_snapshot(
    *,
    bridge_state: tuple[bool, bool] = (True, True),
    wifi_state: tuple[bool, bool] = (True, True),
    bus_state: tuple[bool, bool] = (True, True),
) -> panel_ops.PanelSnapshot:
    return panel_ops.PanelSnapshot(
        layout=panel_ops.PanelLayout.RELEASE_LINK,
        active_release_target=_PRIOR_RELEASE,
        environment_file=_file(b"MQTT_PASSWORD=snapshot-secret\n", 0o600),
        version_file=_file(b"0.5.7", 0o644),
        bridge_service=_service(
            b"bridge-unit",
            enabled=bridge_state[0],
            active=bridge_state[1],
        ),
        wifi_watchdog_service=_service(
            b"wifi-unit",
            enabled=wifi_state[0],
            active=wifi_state[1],
        ),
        bus_watchdog_service=_service(
            b"bus-unit",
            enabled=bus_state[0],
            active=bus_state[1],
        ),
        selected_components=_CORE_COMPONENTS,
    )


def _absent_snapshot() -> panel_ops.PanelSnapshot:
    missing = _file(None, None)
    missing_service = panel_ops.ServiceSnapshot(
        unit_file=missing,
        enabled=False,
        active=False,
    )
    return panel_ops.PanelSnapshot(
        layout=panel_ops.PanelLayout.ABSENT,
        active_release_target=None,
        environment_file=missing,
        version_file=missing,
        bridge_service=missing_service,
        wifi_watchdog_service=missing_service,
        bus_watchdog_service=missing_service,
        selected_components=(),
    )


def _watchdog_residue_snapshot() -> panel_ops.PanelSnapshot:
    missing = _file(None, None)
    missing_service = panel_ops.ServiceSnapshot(
        unit_file=missing,
        enabled=False,
        active=False,
    )
    return panel_ops.PanelSnapshot(
        layout=panel_ops.PanelLayout.LEGACY_FIXED,
        active_release_target=None,
        environment_file=missing,
        version_file=missing,
        bridge_service=missing_service,
        wifi_watchdog_service=_service(
            b"orphaned-wifi-unit",
            enabled=True,
            active=False,
        ),
        bus_watchdog_service=missing_service,
        selected_components=(COMPONENT_WIFI_WATCHDOG,),
    )


async def test_fleet_atomic_moves_use_only_the_verified_coreutils_mover() -> None:
    staged = _staged()
    restore_shell = await _connected(FakeShell())
    await panel_ops._restore_file(
        restore_shell,
        PANEL_ENV_FILE,
        _file(b"restored", 0o600),
        staged,
    )
    commands = (
        panel_ops._stage_promote_command(staged),
        panel_ops._activation_commit_command(staged),
        restore_shell.commands[-1],
        panel_ops._rollback_link_command(_release_snapshot(), staged),
    )
    joined = "\n".join(commands)

    assert (
        "/usr/bin/mv.coreutils --no-clobber --no-target-directory -- "
        f"{panel_ops._staged_temp_path(staged)} {_CANDIDATE_RELEASE}"
    ) in commands[0]
    assert joined.count("/usr/bin/mv.coreutils --force --no-target-directory -- ") == 8
    assert re.search(r"(?<![/A-Za-z0-9_.-])mv\s+-T", joined) is None
    assert "mv -Tf" not in joined
    assert "mv -T -n" not in joined


def test_release_ca_digest_uses_verified_sha256sum_without_a_cut_dependency() -> None:
    staged = _staged((COMPONENT_BRIDGE,))
    path = f"{panel_ops._staged_temp_path(staged)}/mqtt-ca.pem"

    command = panel_ops._release_mqtt_ca_digest_command(
        staged,
        _TEST_MQTT_CA_DIGEST,
    )

    assert command == (
        f"test \"$(/usr/bin/sha256sum -- {path})\" = '{_TEST_MQTT_CA_DIGEST}  {path}'"
    )
    assert " cut " not in command


@pytest.mark.parametrize("result", ("masked-runtime", "bad"))
def test_toolchain_accepts_documented_is_enabled_states(result: str) -> None:
    command = next(
        command
        for _key, capability, command in panel_inspection._TOOLCHAIN_PROBES
        if capability == "systemd_is_enabled"
    )
    script = f"systemctl() {{ printf '%s\\n' {result}; return 1; }}; {command}"

    assert subprocess.run(["sh", "-c", script], check=False).returncode == 0


def test_toolchain_accepts_is_enabled_without_stdout() -> None:
    """An unknown unit prints nothing on stdout on older systemd.

    systemd 250 (Brilliant firmware v26.07.15.1) reports an unknown unit on
    stderr and exits non-zero, leaving stdout empty, where newer systemd prints
    ``not-found``. Inspection must read that as ``not-found`` rather than
    rejecting the panel with ``unsupported_panel_toolchain`` -- otherwise a
    first install can never pass, because the probed unit is the one the
    integration has not installed yet.
    """
    command = next(
        command
        for _key, capability, command in panel_inspection._TOOLCHAIN_PROBES
        if capability == "systemd_is_enabled"
    )
    script = (
        "systemctl() { "
        "printf '%s\\n' 'Failed to get unit file state for brilliant-mqtt.service: "
        "No such file or directory' >&2; "
        "return 1; }; "
    ) + command

    assert subprocess.run(["sh", "-c", script], check=False).returncode == 0


def test_candidate_release_absent_probe_executes_for_present_and_absent(tmp_path: Path) -> None:
    """Run the generated panel script with a real interpreter.

    pathlib.Path has no lexists(); a probe that calls it exits non-zero on the
    panel and the absence check can never succeed.
    """
    target = tmp_path / "0.11.6--aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    temporary = tmp_path / ".0.11.6--aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.tmp"

    def run() -> subprocess.CompletedProcess[str]:
        command = panel_ops.candidate_release_absent_command(str(target), str(temporary))
        command = command.replace(panel_ops._PANEL_PYTHON, shlex.quote(sys.executable))
        return subprocess.run(
            ["/bin/sh", "-c", command],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )

    absent = run()
    assert absent.returncode == 0, absent.stderr
    assert absent.stdout.strip() == "0"

    target.mkdir()
    directory = run()
    assert directory.returncode == 0, directory.stderr
    assert directory.stdout.strip() == "1"
    target.rmdir()

    target.write_text("candidate\n", encoding="utf-8")
    present_file = run()
    assert present_file.returncode == 0, present_file.stderr
    assert present_file.stdout.strip() == "1"
    target.unlink()

    target.symlink_to(tmp_path / "missing-target")
    dangling = run()
    assert dangling.returncode == 0, dangling.stderr
    assert dangling.stdout.strip() == "1"


def _run_reachability(host: str, port: int) -> subprocess.CompletedProcess[str]:
    command = panel_ops.broker_reachability_command(host, port, timeout_seconds=0.2)
    command = command.replace(panel_ops._PANEL_PYTHON, shlex.quote(sys.executable))
    return subprocess.run(
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )


def test_broker_reachability_script_distinguishes_dns_and_refusal() -> None:
    unresolved = _run_reachability("core-mosquitto.invalid", 1883)
    assert unresolved.returncode == 0, unresolved.stderr
    assert panel_ops.interpret_broker_reachability(unresolved.stdout) == "dns"

    refused = _run_reachability("127.0.0.1", 1)
    assert refused.returncode == 0, refused.stderr
    assert panel_ops.interpret_broker_reachability(refused.stdout) == "connection_refused"
    assert "SECRET" not in unresolved.stdout
    assert panel_ops.interpret_broker_reachability("not-a-cause\n") == "connect"


@pytest.mark.parametrize("failure", ["open", "timeout"])
def test_broker_reachability_dual_stack_fallback_survives_first_address_failure(
    failure: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise the real generated script with a disabled or blackholed IPv6 path."""
    clock = [10.0]
    attempts: list[int] = []
    sockets: list[object] = []
    closed: list[object] = []
    budgets: list[float] = []
    addresses = [
        (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2001:db8::1", 1883, 0, 0)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 1883)),
    ]

    class ProbeSocket:
        def __init__(self, family: int, _kind: int, _proto: int) -> None:
            attempts.append(family)
            if family == socket.AF_INET6 and failure == "open":
                raise OSError("IPv6 disabled")
            self.family = family
            self.timeout = 0.0
            sockets.append(self)

        def settimeout(self, value: float) -> None:
            self.timeout = value
            budgets.append(value)

        def connect(self, _address: object) -> None:
            if self.family == socket.AF_INET6:
                clock[0] += self.timeout
                raise TimeoutError

        def close(self) -> None:
            closed.append(self)

    monkeypatch.setattr(socket, "getaddrinfo", lambda *_args, **_kwargs: addresses)
    monkeypatch.setattr(socket, "socket", ProbeSocket)
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    command = panel_ops.broker_reachability_command("broker.example", 1883, timeout_seconds=0.4)
    script = command.split("\n", 1)[1].rsplit("\n", 1)[0]
    exec(script, {})

    assert capsys.readouterr().out.strip() == "ok"
    assert attempts == [socket.AF_INET6, socket.AF_INET]
    assert sockets == closed
    assert all(0 < budget <= 0.4 + 1e-9 for budget in budgets)
    assert clock[0] - 10.0 < 0.4
    if failure == "timeout":
        assert len(budgets) == 2
        assert sum(budgets) <= 0.4 + 1e-9


def _run_reachability_with_fake_dns(
    mode: str,
    tmp_path: Path,
    *,
    timeout_seconds: float = 0.4,
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    """Execute the generated probe. The child scripts DNS and owns any listener."""
    site = tmp_path / "site"
    site.mkdir(parents=True)
    log_path = tmp_path / "socket-log.txt"
    (site / "sitecustomize.py").write_text(
        "import os\n"
        "import socket\n"
        "import time\n"
        "log_path = os.environ['BRILLIANT_SOCKET_LOG']\n"
        "mode = os.environ['BRILLIANT_REACH_MODE']\n"
        "real_socket = socket.socket\n"
        "def note(line):\n"
        "    with open(log_path, 'a', encoding='utf-8') as handle:\n"
        "        handle.write(line + '\\n')\n"
        "if mode == 'ipv6':\n"
        "    listener = real_socket(socket.AF_INET6, socket.SOCK_STREAM)\n"
        "    listener.bind(('::1', 0))\n"
        "    listener.listen(1)\n"
        "    bound = listener.getsockname()[1]\n"
        "    payload = [(\n"
        "        socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, '',\n"
        "        ('::1', bound, 0, 0),\n"
        "    )]\n"
        "    stall = set()\n"
        "else:\n"
        "    listener = real_socket(socket.AF_INET, socket.SOCK_STREAM)\n"
        "    listener.bind(('127.0.0.1', 0))\n"
        "    listener.listen(1)\n"
        "    bound = listener.getsockname()[1]\n"
        "    payload = [\n"
        "        (\n"
        "            socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, '',\n"
        "            ('2001:db8::50', bound, 0, 0),\n"
        "        ),\n"
        "        (\n"
        "            socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '',\n"
        "            ('127.0.0.1', bound),\n"
        "        ),\n"
        "    ]\n"
        "    stall = {'2001:db8::50'}\n"
        "def fake_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):\n"
        "    return payload\n"
        "class RecordingSocket(real_socket):\n"
        "    def __init__(self, family, type, proto=0):\n"
        "        note('open')\n"
        "        super().__init__(family, type, proto)\n"
        "    def settimeout(self, value):\n"
        "        note('timeout ' + repr(value))\n"
        "        super().settimeout(value)\n"
        "    def connect(self, address):\n"
        "        if address[0] in stall:\n"
        "            time.sleep(0.05)\n"
        "            raise TimeoutError()\n"
        "        return super().connect(address)\n"
        "    def close(self):\n"
        "        note('close')\n"
        "        super().close()\n"
        "socket.getaddrinfo = fake_getaddrinfo\n"
        "socket.socket = RecordingSocket\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(site) + os.pathsep + env.get("PYTHONPATH", "")
    env["BRILLIANT_REACH_MODE"] = mode
    env["BRILLIANT_SOCKET_LOG"] = str(log_path)
    command = panel_ops.broker_reachability_command(
        "broker.example",
        1883,
        timeout_seconds=timeout_seconds,
    )
    command = command.replace(panel_ops._PANEL_PYTHON, shlex.quote(sys.executable))
    completed = subprocess.run(
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
        env=env,
    )
    log = log_path.read_text(encoding="utf-8").splitlines() if log_path.exists() else []
    return completed, log


def test_broker_reachability_script_connects_ipv6_and_aaaa_first(tmp_path: Path) -> None:
    """IPv6 sockaddrs are 4-tuples; AAAA-first results must still reach a later address."""
    ipv6_only, ipv6_log = _run_reachability_with_fake_dns("ipv6", tmp_path / "ipv6")
    assert ipv6_only.returncode == 0, ipv6_only.stderr
    assert panel_ops.interpret_broker_reachability(ipv6_only.stdout) == "ok"
    assert ipv6_log.count("open") == ipv6_log.count("close") >= 1

    aaaa_first, aaaa_log = _run_reachability_with_fake_dns("aaaa", tmp_path / "aaaa")
    assert aaaa_first.returncode == 0, aaaa_first.stderr
    assert panel_ops.interpret_broker_reachability(aaaa_first.stdout) == "ok"
    assert aaaa_log.count("open") == aaaa_log.count("close") == 2
    timeouts = [
        float(line.removeprefix("timeout ")) for line in aaaa_log if line.startswith("timeout ")
    ]
    assert len(timeouts) == 2
    assert 0 < timeouts[0] <= 0.2
    assert 0 < timeouts[1] <= 0.4


def test_snapshot_layout_probe_accepts_is_enabled_without_stdout(tmp_path: Path) -> None:
    """The layout probe must not abort when a core unit is absent on systemd 250.

    ``state()`` raises SystemExit(45) for any value outside its known set, and
    an empty string is outside that set, so a panel with no bridge units yet
    fails the snapshot with ``snapshot_failed``.
    """
    stub = tmp_path / "systemctl"
    stub.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "is-enabled" ]; then\n'
        '  echo "Failed to get unit file state for $2: No such file or directory" >&2\n'
        "  exit 1\n"
        "fi\n"
        "block='ActiveState=inactive\\nSubState=dead\\nNRestarts=0\\n'\n"
        'printf "$block\\n$block\\n$block"\n'
    )
    stub.chmod(0o755)
    command = panel_ops.SNAPSHOT_LAYOUT_COMMAND.replace(
        panel_ops._PANEL_PYTHON, shlex.quote(sys.executable)
    )

    result = subprocess.run(
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )

    assert result.returncode == 0, result.stderr
    value = json.loads(result.stdout)
    assert value["enabled"] == dict.fromkeys(value["samples"], False)
    assert len(value["samples"]) == 3
    assert all(samples == ["inactive|dead|0"] * 2 for samples in value["samples"].values())


def test_snapshot_layout_probe_fails_closed_without_is_active_stdout(
    tmp_path: Path,
) -> None:
    """A failed batched systemctl show must abort the layout snapshot."""
    stub = tmp_path / "systemctl"
    stub.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "is-enabled" ]; then\n'
        "  printf 'disabled\\n'\n"
        "  exit 1\n"
        "fi\n"
        'echo "Failed to get properties: Connection refused" >&2\n'
        "exit 1\n"
    )
    stub.chmod(0o755)
    command = panel_ops.SNAPSHOT_LAYOUT_COMMAND.replace(
        panel_ops._PANEL_PYTHON, shlex.quote(sys.executable)
    )

    result = subprocess.run(
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )

    assert result.returncode == 45
    assert result.stderr.strip() == "systemctl_show_failed"


def test_disabled_state_command_accepts_is_enabled_without_stdout(tmp_path: Path) -> None:
    """An absent unit is a valid disabled state on systemd 250."""
    stub = tmp_path / "systemctl"
    stub.write_text(
        "#!/bin/sh\n"
        'echo "Failed to get unit file state for $2: No such file or directory" >&2\n'
        "exit 1\n"
    )
    stub.chmod(0o755)

    result = subprocess.run(
        ["/bin/sh", "-c", panel_ops._disabled_state_command(SERVICE_NAME)],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )

    assert result.returncode == 0, result.stderr


def test_disabled_state_command_rejects_enabled_unit(tmp_path: Path) -> None:
    """The empty-stdout default must not weaken the disabled assertion.

    ``_disabled_state_command`` exists to assert the unit is *not* enabled, so a
    unit that reports ``enabled`` must still fail with 48. This guards the
    systemd-250 empty->not-found default from being an accidentally permissive
    classifier that accepts any state.
    """
    stub = tmp_path / "systemctl"
    stub.write_text("#!/bin/sh\nprintf 'enabled\\n'\n")
    stub.chmod(0o755)

    result = subprocess.run(
        ["/bin/sh", "-c", panel_ops._disabled_state_command(SERVICE_NAME)],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )

    assert result.returncode == 48, result.stdout


def test_release_symlink_validation_preserves_find_failure() -> None:
    command = panel_ops._no_symlinks_command("/dev/null")
    script = f"find() {{ return 23; }}; {command}"

    assert "find /dev/null -type l -print -quit" in command
    assert subprocess.run(["sh", "-c", script], check=False).returncode == 23


async def test_snapshot_panel_reads_exact_bounded_release_state() -> None:
    shell = await _connected(FakeShell(responses=_snapshot_responses()))

    snapshot = await panel_ops.snapshot_panel(shell)

    assert panel_ops.SNAPSHOT_LAYOUT_COMMAND.startswith(
        "/data/switch-embedded/env/bin/python3 - <<'BRILLIANT_MQTT_SNAPSHOT'"
    )
    assert all(
        command.startswith(
            "/data/switch-embedded/env/bin/python3 - <<'BRILLIANT_MQTT_FILE_SNAPSHOT'"
        )
        for command in panel_ops.SNAPSHOT_FILE_COMMANDS.values()
    )
    assert not panel_ops.SNAPSHOT_LAYOUT_COMMAND.startswith("python3 ")
    assert snapshot == _release_snapshot()
    assert shell.commands == [
        panel_ops.SNAPSHOT_LAYOUT_COMMAND,
        panel_ops.SNAPSHOT_FILE_COMMANDS["environment"],
        panel_ops.SNAPSHOT_FILE_COMMANDS["version"],
        panel_ops.SNAPSHOT_FILE_COMMANDS["bridge_unit"],
        panel_ops.SNAPSHOT_FILE_COMMANDS["wifi_unit"],
        panel_ops.SNAPSHOT_FILE_COMMANDS["bus_unit"],
    ]
    assert "snapshot-secret" not in repr(snapshot)
    assert "snapshot-secret" not in repr(snapshot.environment_file)


async def test_snapshot_panel_accepts_only_fully_absent_first_install() -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                layout="absent",
                target=None,
                env=None,
                version=None,
                bridge_unit=None,
                wifi_unit=None,
                bus_unit=None,
                bridge_state=(False, False),
                wifi_state=(False, False),
                bus_state=(False, False),
            )
        )
    )

    assert await panel_ops.snapshot_panel(shell) == _absent_snapshot()


async def test_snapshot_panel_accepts_bridge_less_legacy_watchdog_residue() -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                layout="legacy_fixed",
                target=None,
                env=None,
                version=None,
                bridge_unit=None,
                wifi_unit=b"orphaned-wifi-unit",
                bus_unit=None,
                bridge_state=(False, False),
                wifi_state=(True, False),
                bus_state=(False, False),
            )
        )
    )

    assert await panel_ops.snapshot_panel(shell) == _watchdog_residue_snapshot()


@pytest.mark.parametrize(
    "target",
    [
        "/var/brilliant-mqtt/releases/../../etc",
        "/var/brilliant-mqtt/releases/0.5.7",
        "releases/0.5.7--aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "/var/brilliant-mqtt/releases/0.5.7--AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    ],
)
async def test_snapshot_panel_rejects_release_targets_outside_strict_grammar(
    target: str,
) -> None:
    shell = await _connected(FakeShell(responses=_snapshot_responses(target=target)))

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.snapshot_panel(shell)

    assert str(raised.value) == "snapshot_payload_invalid"


async def test_snapshot_panel_redacts_non_symlink_or_probe_failure() -> None:
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(
                    41,
                    "",
                    "SECRET current is not a symlink",
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.snapshot_panel(shell)

    assert str(raised.value) == "snapshot_probe_failed"
    graph = _exception_graph(raised.value)
    assert graph == [raised.value]
    assert all("SECRET" not in str(error) for error in graph)


_CRASH_LOOP_SAMPLES = ["activating|auto-restart|4", "active|running|5"]


@pytest.mark.parametrize(
    ("layout", "target"),
    [("release_link", _PRIOR_RELEASE), ("legacy_fixed", None)],
)
@pytest.mark.parametrize("component", _CORE_COMPONENTS)
async def test_snapshot_panel_refuses_crash_looping_unit_before_any_file_probe(
    layout: str, target: str | None, component: str
) -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                layout=layout, target=target, samples={component: _CRASH_LOOP_SAMPLES}
            )
        )
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.snapshot_panel(shell)

    assert str(raised.value) == "service_crash_looping"
    assert shell.commands == [panel_ops.SNAPSHOT_LAYOUT_COMMAND]
    assert shell.uploads == []


async def test_snapshot_panel_refuses_restart_counter_crash_loop() -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                samples={COMPONENT_BRIDGE: ["active|running|3", "active|running|5"]}
            )
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="^service_crash_looping$"):
        await panel_ops.snapshot_panel(shell)


@pytest.mark.parametrize("component", _CORE_COMPONENTS)
async def test_snapshot_panel_refuses_crash_evidence_despite_absent_disk_layout(
    component: str,
) -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                layout="absent",
                target=None,
                env=None,
                version=None,
                bridge_unit=None,
                wifi_unit=None,
                bus_unit=None,
                bridge_state=(False, False),
                wifi_state=(False, False),
                bus_state=(False, False),
                samples={component: _CRASH_LOOP_SAMPLES},
            )
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="^service_crash_looping$"):
        await panel_ops.snapshot_panel(shell)
    assert shell.commands == [panel_ops.SNAPSHOT_LAYOUT_COMMAND]
    assert shell.uploads == []


async def test_snapshot_panel_maps_reloading_to_running() -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                samples={COMPONENT_BRIDGE: ["active|running|0", "reloading|reload|0"]}
            )
        )
    )

    assert await panel_ops.snapshot_panel(shell) == _release_snapshot()


@pytest.mark.parametrize("state", ["activating|start|0", "deactivating|stop|0", "unknown||0"])
async def test_snapshot_panel_refuses_unsettled_final_state(state: str) -> None:
    shell = await _connected(
        FakeShell(
            responses=_snapshot_responses(
                samples={COMPONENT_WIFI_WATCHDOG: ["active|running|0", state]}
            )
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised:
        await panel_ops.snapshot_panel(shell)
    assert shell.commands == [panel_ops.SNAPSHOT_LAYOUT_COMMAND]
    # #226: the refusal names the unsettled unit and its bounded systemd state.
    active, sub, _restarts = state.split("|")
    assert isinstance(raised.value, panel_ops.SnapshotProbeUnsettled)
    assert raised.value.service == panel_ops.UnsettledService(COMPONENT_WIFI_WATCHDOG, active, sub)
    assert raised.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="layout",
        reason="unsettled_service",
    )


async def test_snapshot_panel_attaches_bounded_probe_detail() -> None:
    """#406: snapshot_panel records allowlisted step/exit/transport/reason without raw stderr."""
    # Layout probe exit 45 with allowlisted reason
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(45, "", "systemctl_show_failed\n")
            }
        )
    )
    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised:
        await panel_ops.snapshot_panel(shell)
    assert raised.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="layout", exit_status=45, reason="systemctl_show_failed"
    )

    # Arbitrary/secret stderr must not leak into probe_detail.reason
    secret_shell = await _connected(
        FakeShell(
            responses={
                panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(
                    46, "", "SECRET_TOKEN 192.0.2.55 traceback"
                )
            }
        )
    )
    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised_secret:
        await panel_ops.snapshot_panel(secret_shell)
    assert raised_secret.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="layout", exit_status=46, reason=None
    )

    # Transport exception names only class/allowlisted guard code
    class _TimeoutShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if command == panel_ops.SNAPSHOT_LAYOUT_COMMAND:
                raise TimeoutError("192.0.2.55 timed out")
            return await super().run(command)

    timeout_shell = await _connected(_TimeoutShell(responses={}))
    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised_to:
        await panel_ops.snapshot_panel(timeout_shell)
    assert raised_to.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="layout", exit_status=None, transport_error="TimeoutError", reason=None
    )

    # File probe refusal names the specific file step
    file_responses = _snapshot_responses()
    file_responses[panel_ops.SNAPSHOT_FILE_COMMANDS["environment"]] = RunResult(
        42, "", "file_invalid\n"
    )
    file_shell = await _connected(FakeShell(responses=file_responses))
    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised_file:
        await panel_ops.snapshot_panel(file_shell)
    assert raised_file.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="environment", exit_status=42, reason="file_invalid"
    )

    # Trailing allowlisted reason after a benign shell/locale warning line is accepted.
    warn_shell = await _connected(
        FakeShell(
            responses={
                panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(
                    45, "", "sh: warning: setlocale: LC_ALL\nsystemctl_show_failed\n"
                )
            }
        )
    )
    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_probe_failed$") as raised_warn:
        await panel_ops.snapshot_panel(warn_shell)
    assert raised_warn.value.probe_detail == panel_ops.SnapshotProbeDetail(
        step="layout", exit_status=45, reason="systemctl_show_failed"
    )


def test_is_snapshot_timing_retryable_accepts_timing_tokens_and_rejects_arbitrary_stderr(
    tmp_path: Path,
) -> None:
    """#219/#406: exit 46 with call_timeout/sample_gap retries; arbitrary stderr refuses."""
    for stderr in ("", "call_timeout\n", "sample_gap\n"):
        assert panel_ops.is_snapshot_timing_retryable(
            RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", stderr)
        )
    for bad in (
        RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", "unexpected traceback\n"),
        RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", "warning\ncall_timeout\n"),
        RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "out", "call_timeout\n"),
        RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", "call_timeout\n", interrupted=True),
        RunResult(45, "", "call_timeout\n"),
    ):
        assert not panel_ops.is_snapshot_timing_retryable(bad)

    # Real generated layout probe hitting call_timeout must stay retryable.
    stub = tmp_path / "systemctl"
    stub.write_text("#!/bin/sh\nsleep 2\n")
    stub.chmod(0o755)
    fast_sampling = panel_ops.SnapshotSampling(
        window_seconds=0.2,
        minimum_samples=2,
        interval_seconds=0.05,
        deadline_seconds=5.0,
        call_timeout_seconds=0.1,
        maximum_rounds=10,
    )
    command = panel_ops._layout_probe_command(fast_sampling).replace(
        panel_ops._PANEL_PYTHON, shlex.quote(sys.executable)
    )
    proc = subprocess.run(
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )
    assert proc.returncode == panel_ops.SNAPSHOT_TIMING_EXIT
    assert proc.stderr.strip() == "call_timeout"
    assert panel_ops.is_snapshot_timing_retryable(
        RunResult(proc.returncode, proc.stdout, proc.stderr)
    )


def _layout_payload(**changes: object) -> RunResult:
    value: dict[str, object] = {
        "active_release_target": _PRIOR_RELEASE,
        "enabled": dict.fromkeys(_CORE_COMPONENTS, True),
        "layout": "release_link",
        "samples": {component: ["active|running|0"] * 2 for component in _CORE_COMPONENTS},
    }
    value.update(changes)
    return RunResult(0, json.dumps({k: v for k, v in value.items() if v is not _DROP}), "")


_DROP = object()


@pytest.mark.parametrize(
    "payload",
    [
        _layout_payload(samples=_DROP),
        _layout_payload(enabled=_DROP),
        _layout_payload(services={}),
        _layout_payload(enabled={COMPONENT_BRIDGE: True}),
        _layout_payload(enabled=dict.fromkeys(_CORE_COMPONENTS, "yes")),
        _layout_payload(samples={COMPONENT_BRIDGE: ["active|running|0"]}),
        _layout_payload(
            samples={
                COMPONENT_BRIDGE: ["active|running|0"],
                COMPONENT_WIFI_WATCHDOG: ["active|running|0"] * 2,
                COMPONENT_BUS_WATCHDOG: ["active|running|0"] * 2,
            }
        ),
        _layout_payload(
            samples={component: ["active|running|0|x"] for component in _CORE_COMPONENTS}
        ),
        _layout_payload(samples={component: [] for component in _CORE_COMPONENTS}),
        _layout_payload(
            samples={component: ["active|running|0"] * 33 for component in _CORE_COMPONENTS}
        ),
        _layout_payload(layout="partial"),
    ],
)
async def test_snapshot_panel_rejects_malformed_sample_payloads(payload: RunResult) -> None:
    responses = _snapshot_responses()
    responses[panel_ops.SNAPSHOT_LAYOUT_COMMAND] = payload
    shell = await _connected(FakeShell(responses=responses))

    with pytest.raises(panel_ops.PanelOpError, match="^snapshot_payload_invalid$"):
        await panel_ops.snapshot_panel(shell)
    assert shell.commands == [panel_ops.SNAPSHOT_LAYOUT_COMMAND]


_STOP_FAKE = """#!/bin/sh
state_file="{state}"
state="$(cat "$state_file")"
echo "$*" >> "{log}"
case "$1" in
  is-active)
    if [ "$2" = "--quiet" ]; then
      case "$state" in active|reloading) exit 0 ;; *) exit 3 ;; esac
    fi
    printf '%s\\n' "$state"
    case "$state" in active|reloading) exit 0 ;; *) exit 3 ;; esac ;;
  stop)
    printf '%s' "{after_stop}" > "$state_file" ;;
esac
"""


def _run_stop_command(tmp_path: Path, state: str, after_stop: str) -> tuple[int, list[str]]:
    state_file = tmp_path / "state"
    state_file.write_text(state)
    log = tmp_path / "log"
    log.write_text("")
    stub = tmp_path / "systemctl"
    stub.write_text(_STOP_FAKE.format(state=state_file, log=log, after_stop=after_stop))
    stub.chmod(0o755)
    result = subprocess.run(
        ["/bin/sh", "-c", panel_ops._stop_service_command(SERVICE_NAME)],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )
    return result.returncode, log.read_text().splitlines()


@pytest.mark.parametrize("state", ["active", "reloading", "activating", "deactivating", ""])
def test_stop_service_command_stops_every_unsettled_state(tmp_path: Path, state: str) -> None:
    status, calls = _run_stop_command(tmp_path, state, "inactive")

    assert status == 0
    assert f"stop {SERVICE_NAME}" in calls


@pytest.mark.parametrize("state", ["inactive", "failed", "unknown"])
def test_stop_service_command_leaves_settled_units_alone(tmp_path: Path, state: str) -> None:
    status, calls = _run_stop_command(tmp_path, state, "inactive")

    assert status == 0
    assert f"stop {SERVICE_NAME}" not in calls


@pytest.mark.parametrize("after_stop", ["activating", "active", "deactivating"])
def test_stop_service_command_keeps_strict_settled_check(tmp_path: Path, after_stop: str) -> None:
    status, calls = _run_stop_command(tmp_path, "activating", after_stop)

    assert status == 47
    assert f"stop {SERVICE_NAME}" in calls


async def test_snapshot_panel_rejects_oversized_or_malformed_file_payload() -> None:
    responses = _snapshot_responses()
    responses[panel_ops.SNAPSHOT_FILE_COMMANDS["environment"]] = RunResult(
        0,
        "x" * (panel_ops.MAX_SNAPSHOT_WIRE_BYTES + 1),
        "",
    )
    shell = await _connected(FakeShell(responses=responses))

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.snapshot_panel(shell)

    assert str(raised.value) == "snapshot_payload_invalid"


async def test_snapshot_panel_maps_json_recursion_without_raw_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def recursive_json(*_args: object, **_kwargs: object) -> object:
        raise RecursionError("SECRET recursive payload")

    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.panel_ops.json.loads",
        recursive_json,
    )
    shell = await _connected(
        FakeShell(responses={panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(0, "{}", "")})
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.snapshot_panel(shell)

    assert str(raised.value) == "snapshot_payload_invalid"
    assert _exception_graph(raised.value) == [raised.value]


async def test_stage_release_is_write_only_below_unique_release_temp() -> None:
    shell = await _connected(FakeShell())

    staged = await panel_ops.stage_release(
        shell,
        "/trusted/local/payload",
        "0.6.0",
        "MQTT_PASSWORD=staged-secret\n",
        (COMPONENT_BUS_WATCHDOG, COMPONENT_BRIDGE),
        _TRANSACTION_ID,
    )

    assert staged == _staged((COMPONENT_BRIDGE, COMPONENT_BUS_WATCHDOG))
    assert staged.release_target == _CANDIDATE_RELEASE
    assert shell.dir_uploads == [
        (
            "/trusted/local/payload",
            "/var/brilliant-mqtt/releases/.0.6.0--1234567812344abc8def1234567890ab.tmp",
        )
    ]
    assert any(
        path.endswith("/brilliant-mqtt.env") and mode == 0o600 for path, _, mode in shell.uploads
    )
    assert any(path.endswith("/VERSION") and mode == 0o644 for path, _, mode in shell.uploads)
    temporary_ca = (
        "/var/brilliant-mqtt/releases/.0.6.0--1234567812344abc8def1234567890ab.tmp/mqtt-ca.pem"
    )
    assert f"rm -f -- {temporary_ca}" in shell.commands
    assert all("/etc/" not in command for command in shell.commands)
    assert all(PANEL_CURRENT_LINK not in command for command in shell.commands)
    assert all("systemctl" not in command for command in shell.commands)
    validation = panel_ops._release_validation_command(staged)
    assert validation in shell.commands
    assert f"test ! -e {temporary_ca}" in validation
    for required in (
        "app/brilliant_mqtt/__main__.py",
        "vendor",
        "wifi_watchdog/brilliant_wifi_watchdog/run.py",
        "bus_watchdog/brilliant_bus_watchdog/run.py",
        "brilliant-mqtt-release.service",
        "brilliant-wifi-watchdog-release.service",
        "brilliant-bus-watchdog-release.service",
    ):
        assert required in validation


async def test_stage_release_owns_custom_ca_and_validates_exact_binding() -> None:
    shell = await _connected(FakeShell())
    ca_path = f"{_CANDIDATE_RELEASE}/mqtt-ca.pem"

    staged = await panel_ops.stage_release(
        shell,
        "/trusted/local/payload",
        "0.6.0",
        f"MQTT_TLS_CA_FILE={ca_path}\n",
        (COMPONENT_BRIDGE,),
        _TRANSACTION_ID,
        mqtt_ca=_TEST_MQTT_CA,
    )

    temporary_ca = (
        "/var/brilliant-mqtt/releases/.0.6.0--1234567812344abc8def1234567890ab.tmp/mqtt-ca.pem"
    )
    assert staged.release_target == _CANDIDATE_RELEASE
    assert (temporary_ca, _TEST_MQTT_CA, 0o644) in shell.uploads
    assert all(PANEL_MQTT_TLS_DIR not in path for path, _, _ in shell.uploads)
    assert all(PANEL_MQTT_TLS_DIR not in command for command in shell.commands)
    reserved_path_clear = f"rm -f -- {temporary_ca}"
    assert reserved_path_clear in shell.commands
    digest_validation = panel_ops._release_mqtt_ca_digest_command(
        staged,
        _TEST_MQTT_CA_DIGEST,
    )
    assert digest_validation in shell.commands
    assert shell.commands.index(reserved_path_clear) < shell.commands.index(digest_validation)
    validation = panel_ops._release_validation_command(staged)
    assert ca_path in validation
    assert temporary_ca in validation
    assert "MQTT_TLS_CA_FILE=" in validation
    assert "stat -c %a" in validation


async def test_stage_release_ca_digest_mismatch_cleans_transaction_release() -> None:
    staged = _staged((COMPONENT_BRIDGE,))
    digest_validation = panel_ops._release_mqtt_ca_digest_command(
        staged,
        _TEST_MQTT_CA_DIGEST,
    )
    shell = await _connected(
        FakeShell(responses={digest_validation: RunResult(1, "", "SECRET digest mismatch")})
    )
    ca_path = f"{_CANDIDATE_RELEASE}/mqtt-ca.pem"

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            f"MQTT_TLS_CA_FILE={ca_path}\n",
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
            mqtt_ca=_TEST_MQTT_CA,
        )

    assert str(raised.value) == "stage_validation_failed"
    assert shell.commands[-1] == panel_ops._cleanup_staged_command(staged)
    assert PANEL_MQTT_TLS_DIR not in "\n".join(shell.commands)


@pytest.mark.parametrize(
    ("environment", "mqtt_ca"),
    [
        ("ENV=1\n", _TEST_MQTT_CA),
        (f"MQTT_TLS_CA_FILE={_CANDIDATE_RELEASE}/mqtt-ca.pem\n", None),
        ("MQTT_TLS_CA_FILE=/var/brilliant-mqtt/tls/mqtt-ca-deadbeefdeadbeef.pem\n", _TEST_MQTT_CA),
    ],
)
async def test_stage_release_rejects_unbound_custom_ca_before_shell(
    environment: str,
    mqtt_ca: bytes | None,
) -> None:
    shell = await _connected(FakeShell())

    with pytest.raises(panel_ops.PanelOpError, match="invalid_staged_release"):
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            environment,
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
            mqtt_ca=mqtt_ca,
        )

    assert not shell.commands
    assert not shell.dir_uploads
    assert not shell.uploads


class _FailingReleaseCaUploadShell(FakeShell):
    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        if remote_path.endswith("/mqtt-ca.pem"):
            raise OSError("SECRET custom CA transfer failure")
        await super().put_bytes(data, remote_path, mode)


async def test_stage_release_ca_upload_failure_cleans_transaction_release_only() -> None:
    shell = await _connected(_FailingReleaseCaUploadShell())
    ca_path = f"{_CANDIDATE_RELEASE}/mqtt-ca.pem"

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            f"MQTT_TLS_CA_FILE={ca_path}\n",
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
            mqtt_ca=_TEST_MQTT_CA,
        )

    assert str(raised.value) == "stage_upload_failed"
    cleanup = shell.commands[-1]
    assert _CANDIDATE_RELEASE in cleanup
    assert ".0.6.0--1234567812344abc8def1234567890ab.tmp" in cleanup
    assert PANEL_MQTT_TLS_DIR not in cleanup
    assert all(PANEL_MQTT_TLS_DIR not in command for command in shell.commands)


@pytest.mark.parametrize(
    "selected",
    [
        (),
        (COMPONENT_WIFI_WATCHDOG,),
        (COMPONENT_BRIDGE, COMPONENT_BRIDGE),
        (COMPONENT_BRIDGE, "voice"),
        (COMPONENT_BRIDGE, "hue_ca"),
        (COMPONENT_BRIDGE, "ha_mirror"),
        (COMPONENT_BRIDGE, "unknown"),
    ],
)
async def test_stage_release_rejects_invalid_core_selection_before_shell(
    selected: tuple[str, ...],
) -> None:
    shell = await _connected(FakeShell())

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            "ENV=1\n",
            selected,
            _TRANSACTION_ID,
        )

    assert str(raised.value) == "invalid_selected_components"
    assert not shell.commands
    assert not shell.dir_uploads
    assert not shell.uploads


async def test_stage_release_never_interpolates_local_caller_path_into_commands() -> None:
    local_path = "/tmp/payload; touch /tmp/SHOULD_NOT_EXIST"
    shell = await _connected(FakeShell())

    await panel_ops.stage_release(
        shell,
        local_path,
        "0.6.0",
        "ENV=1\n",
        (COMPONENT_BRIDGE,),
        _TRANSACTION_ID,
    )

    assert shell.dir_uploads[0][0] == local_path
    assert all(local_path not in command for command in shell.commands)
    assert all("SHOULD_NOT_EXIST" not in command for command in shell.commands)


async def test_stage_release_maps_upload_failure_without_retaining_secret() -> None:
    shell = await _connected(FakeShell(put_dir_error=OSError("SECRET local transfer detail")))

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            "MQTT_PASSWORD=SECRET\n",
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
        )

    assert str(raised.value) == "stage_upload_failed"
    graph = _exception_graph(raised.value)
    assert graph == [raised.value]
    assert all("SECRET" not in str(error) for error in graph)
    assert any("; rm -rf -- " in command for command in shell.commands)


async def test_panel_preflight_launcher_uses_only_the_validated_release_and_request() -> None:
    request = PreflightRequest(
        setup_id=UUID("87654321-4321-4cba-8fed-ba0987654321"),
        panel_nonce="panel-'nonce",
        ha_nonce="ha-'; touch /tmp/SHOULD_NOT_EXIST; #",
        timeout_seconds=10.0,
    )
    shell = await _connected(FakeShell())

    launched = await panel_ops.panel_preflight_launcher(shell, _staged())(request.to_json())

    assert launched is shell.started_processes[0]
    assert isinstance(launched, FakePanelProcess)
    assert shell.commands[0] == panel_ops._release_validation_command(
        _staged(),
        promoted=True,
    )
    command = shell.commands[1]
    assert (f"export PYTHONPATH='{_CANDIDATE_RELEASE}/app:{_CANDIDATE_RELEASE}/vendor'") in command
    assert ("exec /data/switch-embedded/env/bin/python3 -m brilliant_mqtt.preflight ") in command
    assert f"--environment-file '{_CANDIDATE_RELEASE}/brilliant-mqtt.env' " in command
    assert "--request-json " in command
    assert "set -a" not in command
    assert f". '{_CANDIDATE_RELEASE}/brilliant-mqtt.env'" not in command
    assert "/etc/brilliant-mqtt.env" not in command
    assert "/var/brilliant-mqtt.staging" not in command
    assert "SHOULD_NOT_EXIST" in command
    assert "'\"'\"'" in command
    _assert_valid_posix_shell(command)


async def test_panel_preflight_launcher_rejects_noncanonical_request_before_shell() -> None:
    shell = await _connected(FakeShell())
    launcher = panel_ops.panel_preflight_launcher(shell, _staged())

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await launcher('{"raw-secret":"SECRET request"}')

    assert str(raised.value) == "invalid_preflight_request"
    assert _exception_graph(raised.value) == [raised.value]
    assert "SECRET" not in str(raised.value)
    assert not shell.commands
    assert not shell.started_processes


class _FailingPreflightStartShell(FakeShell):
    async def start(self, command: str) -> FakePanelProcess:
        self._require_connected()
        self.commands.append(command)
        raise RuntimeError("SECRET process start detail")


async def test_panel_preflight_launcher_redacts_process_start_failure() -> None:
    request = PreflightRequest(
        setup_id=UUID("87654321-4321-4cba-8fed-ba0987654321"),
        panel_nonce="panel-nonce",
        ha_nonce="ha-nonce",
        timeout_seconds=10.0,
    )
    shell = await _connected(_FailingPreflightStartShell())

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.panel_preflight_launcher(shell, _staged())(request.to_json())

    assert str(raised.value) == "preflight_start_failed"
    assert _exception_graph(raised.value) == [raised.value]
    assert "SECRET" not in str(raised.value)


class _BlockingPutDirShell(FakeShell):
    def __init__(self) -> None:
        super().__init__()
        self.put_started = asyncio.Event()

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        self._require_connected()
        del local_dir, remote_dir
        self.put_started.set()
        await asyncio.Event().wait()


class _BlockingCancellationCleanupShell(_BlockingPutDirShell):
    def __init__(self) -> None:
        super().__init__()
        self.cleanup_started = asyncio.Event()
        self.cleanup_release = asyncio.Event()
        self.cleanup_finished = asyncio.Event()

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        if "; rm -rf -- " in command:
            self.cleanup_started.set()
            await self.cleanup_release.wait()
            self.cleanup_finished.set()
        return result


async def test_stage_release_cancellation_cleans_unique_candidate_only() -> None:
    shell = await _connected(_BlockingPutDirShell())
    task = asyncio.create_task(
        panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            "ENV=1\n",
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
        )
    )
    await shell.put_started.wait()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    cleanup = shell.commands[-1]
    assert _CANDIDATE_RELEASE in cleanup
    assert _PRIOR_RELEASE not in cleanup
    assert PANEL_MQTT_TLS_DIR not in cleanup
    assert "/etc/" not in cleanup


async def test_stage_release_repeated_cancellation_settles_cleanup_task() -> None:
    shell = await _connected(_BlockingCancellationCleanupShell())
    task = asyncio.create_task(
        panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            "0.6.0",
            "ENV=1\n",
            (COMPONENT_BRIDGE,),
            _TRANSACTION_ID,
        )
    )
    await shell.put_started.wait()

    task.cancel("initial-cancellation")
    await shell.cleanup_started.wait()
    task.cancel("cleanup-cancellation")
    await asyncio.sleep(0)

    cleanup_was_awaited = not task.done()
    shell.cleanup_release.set()
    if task.done():
        await shell.cleanup_finished.wait()
    else:
        with pytest.raises(asyncio.CancelledError) as raised:
            await task
        assert raised.value.args == ("cleanup-cancellation",)
    assert cleanup_was_awaited
    assert shell.cleanup_finished.is_set()


async def test_settled_cleanup_preserves_same_turn_cancellation() -> None:
    loop = asyncio.get_running_loop()
    completion: asyncio.Future[RunResult] = loop.create_future()

    class SameTurnCleanupShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            self._require_connected()
            self.commands.append(command)
            return await completion

    shell = await _connected(SameTurnCleanupShell())
    task = asyncio.create_task(panel_ops._settled_cleanup_run(shell, "cleanup"))
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    loop.call_soon(completion.set_result, RunResult(0, "", ""))
    loop.call_soon(task.cancel, "same-turn-cancellation")

    with pytest.raises(asyncio.CancelledError) as raised:
        await task
    assert raised.value.args == ("same-turn-cancellation",)


async def test_settled_cleanup_treats_child_cancellation_as_cleanup_failure() -> None:
    class InternallyCancelledCleanupShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            self._require_connected()
            self.commands.append(command)
            raise asyncio.CancelledError("child-cancelled")

    shell = await _connected(InternallyCancelledCleanupShell())

    assert await panel_ops._settled_cleanup_run(shell, "cleanup") is False


async def test_settled_cleanup_preserves_latest_repeated_caller_cancellation() -> None:
    cleanup_started = asyncio.Event()
    cleanup_release = asyncio.Event()

    class BlockingCleanupShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            self._require_connected()
            self.commands.append(command)
            cleanup_started.set()
            await cleanup_release.wait()
            return RunResult(0, "", "")

    shell = await _connected(BlockingCleanupShell())
    task = asyncio.create_task(panel_ops._settled_cleanup_run(shell, "cleanup"))
    await cleanup_started.wait()

    task.cancel("first-cancellation")
    await asyncio.sleep(0)
    task.cancel("latest-cancellation")
    await asyncio.sleep(0)
    cleanup_release.set()

    with pytest.raises(asyncio.CancelledError) as raised:
        await task
    assert raised.value.args == ("latest-cancellation",)


async def test_stage_release_surfaces_nonzero_cleanup_without_raw_details() -> None:
    staged = _staged((COMPONENT_BRIDGE,))
    cleanup_command = panel_ops._cleanup_staged_command(staged)
    shell = await _connected(
        FakeShell(
            responses={
                cleanup_command: RunResult(
                    1,
                    "",
                    "SECRET candidate cleanup failure",
                )
            },
            put_dir_error=OSError("SECRET primary transfer failure"),
        )
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            staged.version,
            "MQTT_PASSWORD=SECRET\n",
            staged.selected_components,
            staged.transaction_id,
        )

    assert str(raised.value) == "staged_cleanup_failed"
    assert _exception_graph(raised.value) == [raised.value]


async def test_stage_release_preserves_cancellation_when_cleanup_fails() -> None:
    staged = _staged((COMPONENT_BRIDGE,))
    cleanup_command = panel_ops._cleanup_staged_command(staged)

    class CancelledTransferShell(FakeShell):
        async def put_dir(self, local_dir: str, remote_dir: str) -> None:
            del local_dir, remote_dir
            self._require_connected()
            raise asyncio.CancelledError("caller-cancelled")

    shell = await _connected(
        CancelledTransferShell(
            responses={
                cleanup_command: RunResult(
                    1,
                    "",
                    "SECRET candidate cleanup failure",
                )
            },
        )
    )

    with pytest.raises(asyncio.CancelledError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            staged.version,
            "MQTT_PASSWORD=SECRET\n",
            staged.selected_components,
            staged.transaction_id,
        )

    assert raised.value.args == ("caller-cancelled",)
    assert _exception_graph(raised.value) == [raised.value]


async def test_stage_prepare_failure_uses_active_release_guard_before_cleanup() -> None:
    staged = _staged((COMPONENT_BRIDGE,))
    prepare = panel_ops._stage_prepare_command(staged)
    guarded_cleanup = panel_ops._cleanup_staged_command(staged)
    shell = await _connected(
        FakeShell(
            responses={
                prepare: RunResult(1, "", "SECRET pre-existing release"),
                guarded_cleanup: RunResult(47, "", "SECRET active release guard"),
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.stage_release(
            shell,
            "/trusted/local/payload",
            staged.version,
            "ENV=1\n",
            staged.selected_components,
            staged.transaction_id,
        )

    assert str(raised.value) == "staged_cleanup_failed"
    assert shell.commands == [prepare, guarded_cleanup]
    assert f'test "$(readlink {PANEL_CURRENT_LINK})" != {_CANDIDATE_RELEASE}' in guarded_cleanup
    temporary_cleanup = f"rm -rf -- {panel_ops._staged_temp_path(staged)}; "
    assert guarded_cleanup.startswith(temporary_cleanup)
    assert not guarded_cleanup.removeprefix(temporary_cleanup).startswith("rm -rf -- ")
    assert _exception_graph(raised.value) == [raised.value]


async def test_activate_staged_switches_current_and_converges_only_core_services() -> None:
    shell = await _connected(FakeShell())
    staged = _staged((COMPONENT_BRIDGE, COMPONENT_BUS_WATCHDOG))
    boundary = "<candidate-health-boundary>"

    await panel_ops.activate_staged(
        shell,
        staged,
        on_services_stopped=lambda: shell.commands.append(boundary),
    )

    joined = "\n".join(shell.commands)
    assert f"ln -s {_CANDIDATE_RELEASE}" in joined
    assert "/usr/bin/mv.coreutils --force --no-target-directory --" in joined
    assert PANEL_CURRENT_LINK in joined
    assert shell.commands.count("systemctl daemon-reload") == 1
    for service in (
        SERVICE_NAME,
        WIFI_WATCHDOG_SERVICE_NAME,
        BUS_WATCHDOG_SERVICE_NAME,
    ):
        assert panel_ops._stop_service_command(service) in shell.commands
    assert f"systemctl enable {SERVICE_NAME}" in shell.commands
    assert f"systemctl start {SERVICE_NAME}" in shell.commands
    assert f"systemctl enable {BUS_WATCHDOG_SERVICE_NAME}" in shell.commands
    assert f"systemctl start {BUS_WATCHDOG_SERVICE_NAME}" in shell.commands
    assert any(
        f"systemctl disable {WIFI_WATCHDOG_SERVICE_NAME}" in command for command in shell.commands
    )
    assert f"systemctl start {WIFI_WATCHDOG_SERVICE_NAME}" not in shell.commands
    for forbidden in (VOICE_SERVICE_NAME, HUE_CA_TIMER_NAME, HA_MIRROR_SERVICE_NAME):
        assert forbidden not in joined
    boundary_index = shell.commands.index(boundary)
    initial_stop_indices = [
        next(
            index
            for index, command in enumerate(shell.commands)
            if f"systemctl stop {service}" in command
        )
        for service in (
            SERVICE_NAME,
            WIFI_WATCHDOG_SERVICE_NAME,
            BUS_WATCHDOG_SERVICE_NAME,
        )
    ]
    commit_index = next(
        index
        for index, command in enumerate(shell.commands)
        if command.startswith("if [ -e ") and PANEL_CURRENT_LINK in command
    )
    start_indices = [
        index
        for index, command in enumerate(shell.commands)
        if command.startswith("systemctl start ")
    ]
    assert max(initial_stop_indices) < boundary_index < commit_index
    assert start_indices and boundary_index < min(start_indices)


async def test_activate_staged_boundary_failure_prevents_commit_and_start() -> None:
    shell = await _connected(FakeShell())

    def fail_boundary() -> None:
        raise RuntimeError("SECRET boundary failure")

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.activate_staged(
            shell,
            _staged(),
            on_services_stopped=fail_boundary,
        )

    assert str(raised.value) == "activation_boundary_failed"
    assert not any(command.startswith("if [ -e ") for command in shell.commands)
    assert not any(command.startswith("systemctl start ") for command in shell.commands)
    assert "SECRET" not in repr(raised.value)


async def test_activate_disables_deselected_unit_before_removing_its_file() -> None:
    shell = await _connected(FakeShell())

    await panel_ops.activate_staged(
        shell,
        _staged((COMPONENT_BRIDGE, COMPONENT_BUS_WATCHDOG)),
        on_services_stopped=_noop_boundary,
    )

    disable_index = next(
        index
        for index, command in enumerate(shell.commands)
        if f"systemctl disable {WIFI_WATCHDOG_SERVICE_NAME}" in command
    )
    commit_index = next(
        index
        for index, command in enumerate(shell.commands)
        if command.startswith("if [ -e ") and PANEL_WIFI_WATCHDOG_UNIT_FILE in command
    )
    assert disable_index < commit_index


@pytest.mark.parametrize(
    ("selector", "expected_code"),
    [
        ("cp --", "activation_prepare_failed"),
        (panel_ops._stop_service_command(SERVICE_NAME), "activation_stop_failed"),
        (
            "/usr/bin/mv.coreutils --force --no-target-directory",
            "activation_commit_failed",
        ),
        ("daemon-reload", "activation_reload_failed"),
        ("systemctl enable brilliant-mqtt", "activation_service_failed"),
    ],
)
async def test_activate_staged_cut_points_are_fixed_and_redacted(
    selector: str,
    expected_code: str,
) -> None:
    probe = await _connected(FakeShell())
    await panel_ops.activate_staged(
        probe,
        _staged(),
        on_services_stopped=_noop_boundary,
    )
    failed_command = next(
        command for command in probe.commands if command == selector or selector in command
    )
    shell = await _connected(
        FakeShell(responses={failed_command: RunResult(1, "", "SECRET remote command detail")})
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.activate_staged(
            shell,
            _staged(),
            on_services_stopped=_noop_boundary,
        )

    assert str(raised.value) == expected_code
    assert _exception_graph(raised.value) == [raised.value]
    assert "SECRET" not in repr(raised.value)


async def test_rollback_restores_exact_files_link_and_every_service_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = _release_snapshot(
        bridge_state=(True, False),
        wifi_state=(False, True),
        bus_state=(True, True),
    )
    snapshot = replace(snapshot, baseline=RollbackBaseline("c" * 32, "d" * 64, {}))
    shell = await _connected(FakeShell())
    observed = 0

    async def verify_snapshot(_shell: FakeShell) -> panel_ops.PanelSnapshot:
        nonlocal observed
        observed += 1
        return snapshot

    monkeypatch.setattr(panel_ops, "snapshot_panel", verify_snapshot)

    await panel_ops.rollback_snapshot(shell, snapshot, _staged())

    assert observed == 1
    uploaded = {(data, mode) for _, data, mode in shell.uploads}
    assert (b"MQTT_PASSWORD=snapshot-secret\n", 0o600) in uploaded
    assert (b"0.5.7", 0o644) in uploaded
    assert (b"bridge-unit", 0o644) in uploaded
    assert (b"wifi-unit", 0o644) in uploaded
    assert (b"bus-unit", 0o644) in uploaded
    joined = "\n".join(shell.commands)
    assert f"ln -s {_PRIOR_RELEASE}" in joined
    assert _CANDIDATE_RELEASE not in joined
    assert shell.commands.count("systemctl daemon-reload") == 1
    assert f"systemctl enable {SERVICE_NAME}" in shell.commands
    assert any(f"systemctl stop {SERVICE_NAME}" in command for command in shell.commands)
    assert any(
        f"systemctl disable {WIFI_WATCHDOG_SERVICE_NAME}" in command for command in shell.commands
    )
    assert f"systemctl start {WIFI_WATCHDOG_SERVICE_NAME}" in shell.commands
    assert f"systemctl enable {BUS_WATCHDOG_SERVICE_NAME}" in shell.commands
    assert f"systemctl start {BUS_WATCHDOG_SERVICE_NAME}" in shell.commands
    for forbidden in (VOICE_SERVICE_NAME, HUE_CA_TIMER_NAME, HA_MIRROR_SERVICE_NAME):
        assert forbidden not in joined


async def test_first_install_rollback_removes_candidate_files_and_verifies_inactive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = replace(_absent_snapshot(), baseline=RollbackBaseline("c" * 32, "d" * 64, {}))
    shell = await _connected(FakeShell())
    monkeypatch.setattr(panel_ops, "snapshot_panel", lambda _shell: _async_value(snapshot))

    await panel_ops.rollback_snapshot(shell, snapshot, _staged())

    joined = "\n".join(shell.commands)
    for path in (
        PANEL_ENV_FILE,
        PANEL_VERSION_FILE,
        PANEL_UNIT_FILE,
        PANEL_WIFI_WATCHDOG_UNIT_FILE,
        PANEL_BUS_WATCHDOG_UNIT_FILE,
        PANEL_CURRENT_LINK,
    ):
        assert path in joined
    for service in (
        SERVICE_NAME,
        WIFI_WATCHDOG_SERVICE_NAME,
        BUS_WATCHDOG_SERVICE_NAME,
    ):
        assert f"systemctl start {service}" not in shell.commands
        assert any(f"systemctl stop {service}" in command for command in shell.commands)
    for service, unit_file in (
        (SERVICE_NAME, PANEL_UNIT_FILE),
        (WIFI_WATCHDOG_SERVICE_NAME, PANEL_WIFI_WATCHDOG_UNIT_FILE),
        (BUS_WATCHDOG_SERVICE_NAME, PANEL_BUS_WATCHDOG_UNIT_FILE),
    ):
        disable_index = next(
            index
            for index, command in enumerate(shell.commands)
            if f"systemctl disable {service}" in command
        )
        remove_index = shell.commands.index(f"rm -f -- {unit_file}")
        assert disable_index < remove_index


async def test_rollback_restores_bridge_less_legacy_watchdog_residue_exactly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = replace(
        _watchdog_residue_snapshot(), baseline=RollbackBaseline("c" * 32, "d" * 64, {})
    )
    shell = await _connected(FakeShell())
    observed: list[panel_ops.PanelSnapshot] = []

    async def verify_snapshot(_shell: FakeShell) -> panel_ops.PanelSnapshot:
        observed.append(snapshot)
        return snapshot

    monkeypatch.setattr(panel_ops, "snapshot_panel", verify_snapshot)

    await panel_ops.rollback_snapshot(shell, snapshot, _staged())

    assert observed == [snapshot]
    uploaded = {(path, data, mode) for path, data, mode in shell.uploads}
    assert any(
        path.startswith(f"{PANEL_WIFI_WATCHDOG_UNIT_FILE}.rollback-")
        and data == b"orphaned-wifi-unit"
        and mode == 0o644
        for path, data, mode in uploaded
    )
    assert any(
        command.endswith(f" {PANEL_WIFI_WATCHDOG_UNIT_FILE}")
        and "/usr/bin/mv.coreutils --force --no-target-directory --" in command
        for command in shell.commands
    )
    assert not any(path == PANEL_UNIT_FILE for path, _, _ in uploaded)
    assert not any(path == PANEL_ENV_FILE for path, _, _ in uploaded)
    assert f"systemctl enable {WIFI_WATCHDOG_SERVICE_NAME}" in shell.commands
    assert f"systemctl start {WIFI_WATCHDOG_SERVICE_NAME}" not in shell.commands
    assert f"systemctl start {SERVICE_NAME}" not in shell.commands


async def _async_value[T](value: T) -> T:
    return value


async def test_rollback_requires_exact_resnapshot_equality(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = replace(_release_snapshot(), baseline=RollbackBaseline("c" * 32, "d" * 64, {}))
    mismatched = replace(
        snapshot,
        active_release_target=(
            "/var/brilliant-mqtt/releases/0.5.8--bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        ),
    )
    monkeypatch.setattr(panel_ops, "snapshot_panel", lambda _shell: _async_value(mismatched))
    shell = await _connected(FakeShell())

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.rollback_snapshot(shell, snapshot, _staged())

    assert str(raised.value) == "rollback_verification_failed"


async def test_rollback_surfaces_nonzero_temporary_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = replace(_release_snapshot(), baseline=RollbackBaseline("c" * 32, "d" * 64, {}))
    staged = _staged()
    cleanup_command = panel_ops._rollback_cleanup_command(staged)
    shell = await _connected(
        FakeShell(
            responses={
                cleanup_command: RunResult(
                    1,
                    "",
                    "SECRET rollback cleanup failure",
                )
            }
        )
    )
    monkeypatch.setattr(
        panel_ops,
        "snapshot_panel",
        lambda _shell: _async_value(snapshot),
    )

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.rollback_snapshot(shell, snapshot, staged)

    assert str(raised.value) == "rollback_cleanup_failed"
    assert _exception_graph(raised.value) == [raised.value]


async def test_rollback_preserves_cancellation_when_temporary_cleanup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshot = replace(_release_snapshot(), baseline=RollbackBaseline("c" * 32, "d" * 64, {}))
    staged = _staged()
    cleanup_command = panel_ops._rollback_cleanup_command(staged)
    shell = await _connected(
        FakeShell(
            responses={
                cleanup_command: RunResult(
                    1,
                    "",
                    "SECRET rollback cleanup failure",
                )
            }
        )
    )

    async def cancelled_snapshot(_shell: FakeShell) -> panel_ops.PanelSnapshot:
        raise asyncio.CancelledError("caller-cancelled")

    monkeypatch.setattr(panel_ops, "snapshot_panel", cancelled_snapshot)

    with pytest.raises(asyncio.CancelledError) as raised:
        await panel_ops.rollback_snapshot(shell, snapshot, staged)

    assert raised.value.args == ("caller-cancelled",)
    assert _exception_graph(raised.value) == [raised.value]


async def test_rollback_cleanup_covers_activation_and_restore_secret_temps() -> None:
    staged = _staged()
    command = panel_ops._rollback_cleanup_command(staged)

    assert f"{PANEL_ENV_FILE}.fleet-{staged.transaction_id.hex}.tmp" in command
    assert f"{PANEL_ENV_FILE}.rollback-{staged.transaction_id.hex}.tmp" in command
    assert _CANDIDATE_RELEASE not in command
    assert _PRIOR_RELEASE not in command
    assert PANEL_MQTT_TLS_DIR not in command


async def test_cleanup_staged_removes_only_inactive_candidate_release() -> None:
    shell = await _connected(FakeShell())

    await panel_ops.cleanup_staged(shell, _staged())

    assert len(shell.commands) == 1
    command = shell.commands[0]
    assert _CANDIDATE_RELEASE in command
    assert _PRIOR_RELEASE not in command
    assert PANEL_ENV_FILE not in command
    assert PANEL_MQTT_TLS_DIR not in command
    assert "systemctl" not in command


async def test_cleanup_staged_command_refuses_non_symlink_current() -> None:
    staged = _staged()
    command = panel_ops._cleanup_staged_command(staged)
    temporary_cleanup = f"rm -rf -- {panel_ops._staged_temp_path(staged)}; "
    assert command.startswith(temporary_cleanup)
    guard, separator, removal = command.removeprefix(temporary_cleanup).partition("; rm -rf -- ")

    assert separator
    assert f"test -L {PANEL_CURRENT_LINK} || exit" in guard
    assert _CANDIDATE_RELEASE in removal
    assert panel_ops._staged_temp_path(staged) not in removal


async def test_cleanup_staged_command_refuses_active_candidate_exactly() -> None:
    staged = _staged()
    command = panel_ops._cleanup_staged_command(staged)
    temporary_cleanup = f"rm -rf -- {panel_ops._staged_temp_path(staged)}; "
    assert command.startswith(temporary_cleanup)
    guard, separator, removal = command.removeprefix(temporary_cleanup).partition("; rm -rf -- ")

    assert separator
    assert f'test "$(readlink {PANEL_CURRENT_LINK})" != {_CANDIDATE_RELEASE} || exit' in guard
    assert _CANDIDATE_RELEASE in removal
    assert panel_ops._staged_temp_path(staged) not in removal


async def test_restart_candidate_verifies_link_and_restarts_only_bridge() -> None:
    shell = await _connected(FakeShell())
    boundary = "<candidate-health-boundary>"

    await panel_ops.restart_candidate(
        shell,
        _staged(),
        on_service_stopped=lambda: shell.commands.append(boundary),
    )

    assert any(f"readlink {PANEL_CURRENT_LINK}" in command for command in shell.commands)
    boundary_index = shell.commands.index(boundary)
    stop_index = next(
        index for index, command in enumerate(shell.commands) if "systemctl stop" in command
    )
    start_index = shell.commands.index(f"systemctl start {SERVICE_NAME}")
    assert stop_index < boundary_index < start_index
    assert shell.commands[-1] == f"systemctl is-active --quiet {SERVICE_NAME}"
    joined = "\n".join(shell.commands)
    assert WIFI_WATCHDOG_SERVICE_NAME not in joined
    assert BUS_WATCHDOG_SERVICE_NAME not in joined


@pytest.mark.parametrize("exit_status", [1, 127])
async def test_uninstall_preserves_payload_and_backups_on_restore_failure(exit_status: int) -> None:
    class RestoreFailureShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" in command:
                return RunResult(exit_status, "", "restoration failed")
            return await super().run(command)

    shell = await _connected(RestoreFailureShell())
    with pytest.raises(panel_ops.PanelOpError, match=f"exited {exit_status}"):
        await panel_ops.uninstall(shell)
    assert not any(command.startswith("rm ") for command in shell.commands)


@pytest.mark.parametrize("outcome", ["success", "incomplete", "import_failure", "bus_failure"])
async def test_uninstall_restore_script_propagates_result_and_runtime_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    # Execute the actual remote Python body with a tiny importable restoration stub.
    var_dir = tmp_path / "panel"
    state = var_dir / "state" / "virtual-sliders.json"
    state.parent.mkdir(parents=True)
    state.write_text(
        json.dumps(
            {
                "same": {
                    "original_slider_config": _SLIDER_ORIGINAL_B64,
                    "config_device_id": "panel",
                    "config_peripheral_id": "faceplate_peripheral",
                    "config_var_name": "slider_config:0",
                }
            }
        )
    )
    package = var_dir / "app" / "brilliant_mqtt"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    if outcome != "import_failure":
        operation = (
            "raise RuntimeError('bus startup failed')"
            if outcome == "bus_failure"
            else ("path.write_text('{}'); return True" if outcome == "success" else "return False")
        )
        (package / "virtual_sliders.py").write_text(
            f"async def restore_all_persisted_slider_bindings(path):\n    {operation}\n"
        )
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(var_dir))

    class ExecuteShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                return RunResult(0, "", "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    shell = ExecuteShell()
    if outcome == "success":
        await panel_ops._restore_virtual_sliders_on_uninstall(shell)
    else:
        with pytest.raises(panel_ops.PanelOpError, match="exited 1"):
            await panel_ops._restore_virtual_sliders_on_uninstall(shell)
    assert state.exists()


@pytest.mark.parametrize(
    "case", ["old_malformed", "scalar", "missing", "custom", "mixed", "unretired"]
)
async def test_uninstall_validates_ledger_independently_and_uses_effective_layout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    var_dir = tmp_path / "panel"
    directory = var_dir / ("alternate" if case == "custom" else "state")
    directory.mkdir(parents=True)
    state = directory / "virtual-sliders.json"
    valid_row = {
        "original_slider_config": _SLIDER_ORIGINAL_B64,
        "config_device_id": "panel",
        "config_peripheral_id": "faceplate_peripheral",
        "config_var_name": "slider_config:0",
    }
    contents = {
        "old_malformed": "invalid JSON",
        "scalar": json.dumps({"A": "exact"}),
        "missing": json.dumps({"A": {"config_var_name": "slider_config:0"}}),
    }.get(case, json.dumps({"A": valid_row}))
    state.write_text(contents)
    legacy = var_dir / "app" / "brilliant_mqtt"
    legacy.mkdir(parents=True)
    (legacy / "__init__.py").write_text("")
    # Models old helpers which incorrectly report success without retiring a backup.
    (legacy / "virtual_sliders.py").write_text(
        "async def restore_all_persisted_slider_bindings(path):\n    return True\n"
    )
    if case == "mixed":
        active = var_dir / "current" / "app" / "brilliant_mqtt"
        active.mkdir(parents=True)
        (active / "__init__.py").write_text("")
        (active / "virtual_sliders.py").write_text(
            "async def restore_all_persisted_slider_bindings(path):\n"
            "    path.write_text('{}')\n    return True\n"
        )
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(var_dir))

    class LocalRestoreShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            self.commands.append(command)
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                env = f'MOTION_DESIRED_STATE_DIR="{directory}"' if case == "custom" else ""
                return RunResult(0, env, "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    shell = LocalRestoreShell()
    if case == "mixed":
        await panel_ops._restore_virtual_sliders_on_uninstall(shell)
        assert state.read_text() == "{}"
    else:
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops._restore_virtual_sliders_on_uninstall(shell)
        assert state.read_text() == contents


async def test_uninstall_requires_confirmed_ssh_exit_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from custom_components.brilliant_mqtt.shell import _LegacyAsyncsshShell

    commands: list[str] = []

    class Connection:
        async def run(self, command: str, **kwargs: object) -> SimpleNamespace:
            # The supervisor's final argument is the original command. The
            # first invocation only reads the current generation.
            command = shlex.split(command)[-1]
            if not command:
                return SimpleNamespace(exit_status=0, stdout="a" * 32, stderr="")
            commands.append(command)
            status = None if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" in command else 0
            stdout = (
                "LoadState=loaded\nActiveState=inactive\nMainPID=0\nControlPID=0\n"
                if command == panel_ops._UNINSTALL_BRIDGE_STATE_COMMAND
                else ""
            )
            return SimpleNamespace(exit_status=status, stdout=stdout, stderr="")

    async def no_baseline(shell: object) -> bool:
        return False

    monkeypatch.setattr(panel_ops, "baseline_retained", no_baseline)
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", Connection())
    with pytest.raises(panel_ops.PanelOpError, match="exited -1"):
        await panel_ops.uninstall(shell)
    assert not any(command.startswith("rm ") for command in commands)


@pytest.mark.parametrize(
    "case",
    ["singlequote", "relative", "unquoted_space", "unsupported", "conflict", "truncated", "alias"],
)
async def test_uninstall_resolves_effective_paths_and_validates_all_originals_before_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    var_dir = tmp_path / "panel"
    working = var_dir / "current" / "app"
    package = working / "brilliant_mqtt"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    marker = tmp_path / "restore-called"
    (package / "virtual_sliders.py").write_text(
        "from pathlib import Path\n"
        "async def restore_all_persisted_slider_bindings(path):\n"
        f"    Path({str(marker)!r}).write_text('called')\n"
        "    path.write_text('{}')\n    return True\n"
    )
    custom = (working / "relative") if case == "relative" else var_dir / "custom state"
    custom.mkdir()
    state = custom / "virtual-sliders.json"
    row = {
        "original_slider_config": _SLIDER_ORIGINAL_B64,
        "config_device_id": "panel",
        "config_peripheral_id": "faceplate_peripheral",
        "config_var_name": "slider_config:0",
    }
    if case in ("singlequote", "relative", "unquoted_space", "unsupported"):
        state.write_text("invalid ledger")
    else:
        state.write_text(json.dumps({"A": row}))
    if case == "truncated":
        row["original_slider_config"] = _SLIDER_ORIGINAL_B64[:-12]
        state.write_text(json.dumps({"A": row}))
    default = var_dir / "state"
    if case == "alias":
        default.symlink_to(custom, target_is_directory=True)
    elif case == "conflict":
        default.mkdir()
        # Another valid Thrift original, at the same physical coordinate.
        native = base64.b64decode(_SLIDER_ORIGINAL_B64)
        other = base64.b64encode(native.replace(b"group_83", b"group_84")).decode()
        (default / "virtual-sliders.json").write_text(
            json.dumps({"B": {**row, "original_slider_config": other}})
        )
    if case == "singlequote":
        value = f"'{custom}'"
    elif case == "relative":
        value = "relative"
    elif case == "unquoted_space":
        value = str(custom)
    elif case == "unsupported":
        value = '"ambiguous\\q"'
    else:
        value = f'"{custom}"'
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(var_dir))

    class ExecuteShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if command.startswith("systemctl show"):
                return RunResult(0, str(working), "")
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                return RunResult(0, f"MOTION_DESIRED_STATE_DIR={value}\n", "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    before = state.read_text()
    if case == "alias":
        await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert state.read_text() == "{}"
        assert marker.exists()
    else:
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert state.read_text() == before
        assert not marker.exists()


@pytest.mark.parametrize(
    "case",
    [
        "old_relative",
        "old_invalid",
        "old_absolute",
        "multiline_single",
        "multiline_double",
        "null_orphan",
        "staging",
    ],
)
async def test_uninstall_accounts_for_displaced_ledgers_and_ambiguous_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    var_dir = tmp_path / "panel"
    old = var_dir / "releases" / "old" / "app"
    active = var_dir / "releases" / "new" / "app"
    package = active / "brilliant_mqtt"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (var_dir / "current").symlink_to(active.parent, target_is_directory=True)
    marker = tmp_path / "restored-path"
    (package / "virtual_sliders.py").write_text(
        "from pathlib import Path\n"
        "async def restore_all_persisted_slider_bindings(path):\n"
        f"    Path({str(marker)!r}).write_text(str(path))\n"
        "    path.write_text('{}')\n    return True\n"
    )
    if case == "staging":
        directory = tmp_path / "staging" / "state"
        monkeypatch.setattr(panel_ops, "_STAGING_DIR", str(tmp_path / "staging"))
    elif case == "old_absolute":
        directory = var_dir / "previous absolute"
    elif case.startswith("old_"):
        directory = old / "relative"
    else:
        directory = var_dir / "custom"
    directory.mkdir(parents=True)
    state = directory / "virtual-sliders.json"
    row: dict[str, object] = {
        "original_slider_config": _SLIDER_ORIGINAL_B64,
        "config_device_id": "panel",
        "config_peripheral_id": "faceplate_peripheral",
        "config_var_name": "slider_config:0",
    }
    if case == "null_orphan":
        row.update(orphaned=True, slider_id="A", original_slider_config=None)
    state.write_text("invalid" if case == "old_invalid" else json.dumps({"A": row}))
    env = (
        "MOTION_DESIRED_STATE_DIR=relative\n"
        if case.startswith("old_") or case == "staging"
        else f"MOTION_DESIRED_STATE_DIR='{directory}'\n"
    )
    if case.startswith("multiline_"):
        quote = "'" if case == "multiline_single" else '"'
        env += f"OPERATOR_NOTES={quote}notes:\nMOTION_DESIRED_STATE_DIR=/unused/example\n{quote}\n"
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(var_dir))

    class ExecuteShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if command.startswith("systemctl show"):
                return RunResult(0, str(var_dir / "current" / "app"), "")
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                return RunResult(0, env, "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    saved = state.read_text()
    if case in ("old_relative", "old_absolute", "staging"):
        await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert state.read_text() == "{}"
        assert marker.read_text() == str(state)
    else:
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert state.read_text() == saved
        assert not marker.exists()


@pytest.mark.parametrize("mode", [None, "virtual_dimmer", "stepped", "gesture_50"])
async def test_uninstall_restore_accepts_absent_or_unbound_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str | None
) -> None:
    if mode:
        state = tmp_path / "absent" / "state" / "virtual-sliders.json"
        state.parent.mkdir(parents=True)
        state.write_text(
            json.dumps(
                {
                    "fan": {
                        "original_slider_config": None,
                        "mode": mode,
                        "config_device_id": "panel",
                        "config_peripheral_id": "faceplate_peripheral",
                        "config_var_name": "slider_config:0",
                    }
                }
            )
        )
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(tmp_path / "absent"))
    monkeypatch.setattr(panel_ops, "_STAGING_DIR", str(tmp_path / "absent-staging"))

    class ExecuteShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                return RunResult(0, "", "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())


@pytest.mark.parametrize(
    "case",
    [
        "stop_failed_active",
        "stop_failed_inactive",
        "active",
        "failed",
        "unknown",
        "main_pid",
        "control_pid",
        "bad_load",
        "query_failed",
        "query_unknown_exit",
        "stop_timeout",
        "query_timeout",
        "absent",
        "absent_without_pid_properties",
        "absent_nonzero_query",
        "stop_unknown_exit",
        "absent_unknown_query",
        "absent_killed_query",
        "absent_transport_query",
        "absent_killed_stop",
        "absent_transport_stop",
        "stopped",
    ],
)
async def test_uninstall_requires_positive_writer_quiescence_before_any_restore(case: str) -> None:
    stop = f"systemctl disable --now {SERVICE_NAME}"
    status = "LoadState=loaded\nActiveState=inactive\nMainPID=0\nControlPID=0\n"
    if case in ("stop_failed_active", "active"):
        status = status.replace("ActiveState=inactive", "ActiveState=active")
    elif case == "failed":
        status = status.replace("ActiveState=inactive", "ActiveState=failed")
    elif case == "main_pid":
        status = status.replace("MainPID=0", "MainPID=42")
    elif case == "control_pid":
        status = status.replace("ControlPID=0", "ControlPID=42")
    elif case == "bad_load":
        status = status.replace("LoadState=loaded", "LoadState=bad-setting")
    elif case.startswith("absent"):
        status = status.replace("LoadState=loaded", "LoadState=not-found")
        if case == "absent_without_pid_properties":
            status = "LoadState=not-found\nActiveState=inactive\n"
    elif case == "unknown":
        status = ""
    abnormal = {
        "absent_killed_query": 137,
        "absent_transport_query": 255,
        "absent_killed_stop": 137,
        "absent_transport_stop": 255,
    }
    responses = {
        stop: RunResult(
            abnormal[case]
            if case in abnormal and case.endswith("_stop")
            else -1
            if case == "stop_unknown_exit"
            else (1 if case.startswith(("stop_failed", "absent")) else 0),
            "",
            "",
        ),
        panel_ops._UNINSTALL_BRIDGE_STATE_COMMAND: RunResult(
            abnormal[case]
            if case in abnormal and case.endswith("_query")
            else 1
            if case in ("query_failed", "absent_nonzero_query")
            else (-1 if case in ("query_unknown_exit", "absent_unknown_query") else 0),
            status,
            "",
        ),
    }
    errors: dict[str, Exception] = {}
    if case == "stop_timeout":
        errors[stop] = TimeoutError()
    elif case == "query_timeout":
        errors[panel_ops._UNINSTALL_BRIDGE_STATE_COMMAND] = TimeoutError()
    shell = await _connected(FakeShell(responses=responses, run_errors=errors))
    if case in ("absent", "absent_without_pid_properties", "absent_nonzero_query", "stopped"):
        await panel_ops.uninstall(shell)
        assert shell.virtual_sliders_restored
        assert any(command.startswith("rm -rf") for command in shell.commands)
    else:
        with pytest.raises((panel_ops.PanelOpError, TimeoutError)):
            await panel_ops.uninstall(shell)
        assert not shell.virtual_sliders_restored
        assert not any(command.startswith("rm ") for command in shell.commands)


@pytest.mark.parametrize(
    "case",
    [
        "file_external",
        "default_external",
        "root_external",
        "staging_external",
        "dangling",
        "file_internal",
        "configured_external",
        "configured_external_alias",
    ],
)
async def test_uninstall_confines_inferred_recovery_files_to_owned_removal_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    var_dir = tmp_path / "panel"
    outside = tmp_path / "outside"
    outside.mkdir()
    root = outside / "payload" if case == "root_external" else var_dir
    package = root / "app" / "brilliant_mqtt"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    if case == "root_external":
        var_dir.symlink_to(root, target_is_directory=True)
    staging = tmp_path / "staging"
    if case == "staging_external":
        other_root = outside / "stage"
        other_root.mkdir()
        staging.symlink_to(other_root, target_is_directory=True)
    marker = tmp_path / "helper-called"
    (package / "virtual_sliders.py").write_text(
        "from pathlib import Path\n"
        "async def restore_all_persisted_slider_bindings(path):\n"
        f"    Path({str(marker)!r}).write_text(str(path))\n"
        "    path.write_text('{}')\n    return True\n"
    )
    ledger = (
        root / "state"
        if case in ("file_internal", "root_external", "staging_external")
        else outside
    ) / "virtual-sliders.json"
    ledger.parent.mkdir(exist_ok=True)
    ledger.write_text(
        json.dumps(
            {
                "A": {
                    "original_slider_config": _SLIDER_ORIGINAL_B64,
                    "config_device_id": "panel",
                    "config_peripheral_id": "faceplate_peripheral",
                    "config_var_name": "slider_config:0",
                }
            }
        )
    )
    if case in (
        "file_internal",
        "file_external",
        "dangling",
        "default_external",
        "configured_external_alias",
    ):
        parent = root / ("state" if case == "default_external" else "incidental")
        parent.mkdir(exist_ok=True)
        target = outside / "absent.json" if case == "dangling" else ledger
        (parent / "virtual-sliders.json").symlink_to(target)
    environment = (
        f"MOTION_DESIRED_STATE_DIR='{outside}'\n" if case.startswith("configured_external") else ""
    )
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(var_dir))
    monkeypatch.setattr(panel_ops, "_STAGING_DIR", str(staging))

    class ExecuteShell(FakeShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_RESTORE_VIRTUAL_SLIDERS" not in command:
                return RunResult(0, environment, "")
            body = command.split("\n", 1)[1].rsplit("\n", 1)[0]
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-I", "-c", body],
                capture_output=True,
                text=True,
                check=False,
            )
            return RunResult(result.returncode, result.stdout, result.stderr)

    original = ledger.read_text()
    if case in ("file_internal", "configured_external", "configured_external_alias"):
        await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert ledger.read_text() == "{}"
        assert marker.read_text() == str(ledger)
    else:
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops._restore_virtual_sliders_on_uninstall(ExecuteShell())
        assert ledger.read_text() == original
        assert not marker.exists()


@pytest.mark.parametrize("layout", ["legacy_fixed", "release_link"])
async def test_generated_sampler_refuses_installed_crash_loop_before_file_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, layout: str
) -> None:
    """Execute the actual panel probe, then pass its result through snapshot_panel."""
    current = tmp_path / "current"
    legacy = tmp_path / "brilliant-mqtt.env"
    if layout == "release_link":
        current.symlink_to(_PRIOR_RELEASE)
    else:
        legacy.write_text("installed")
    stub = tmp_path / "systemctl"
    stub.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        "  is-enabled) echo enabled ;;\n"
        "  is-active) echo activating; exit 3 ;;\n"
        "  show)\n"
        "    block='ActiveState=activating\\nSubState=auto-restart\\nNRestarts=4\\n'\n"
        '    printf "$block\\n$block\\n$block" ;;\n'
        "esac\n"
    )
    stub.chmod(0o755)
    command = (
        panel_ops.SNAPSHOT_LAYOUT_COMMAND.replace(
            panel_ops._PANEL_PYTHON, shlex.quote(sys.executable)
        )
        .replace(PANEL_CURRENT_LINK, str(current))
        .replace(PANEL_ENV_FILE, str(legacy))
    )
    result = await asyncio.to_thread(
        subprocess.run,
        ["/bin/sh", "-c", command],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}"},
    )
    shell = await _connected(
        FakeShell(
            responses={
                panel_ops.SNAPSHOT_LAYOUT_COMMAND: RunResult(
                    result.returncode, result.stdout, result.stderr
                )
            }
        )
    )

    with pytest.raises(panel_ops.PanelOpError, match="^service_crash_looping$"):
        await panel_ops.snapshot_panel(shell)
    assert shell.commands == [panel_ops.SNAPSHOT_LAYOUT_COMMAND]
    assert shell.uploads == []


# --- #226: a refused capture re-snapshot finalizes its own baseline ------------

_CAPTURED = {"identifier": "c" * 32, "digest": "d" * 64, "identities": {}}


class _CaptureShell(FakeShell):
    async def start(self, command: str) -> PanelProcess:
        if "BRILLIANT_BASELINE_CAPTURE" in command:
            self.commands.append("<capture>")
            return FakePanelProcess(RunResult(0, json.dumps(_CAPTURED), ""))
        return await super().start(command)


async def _capture_with(
    monkeypatch: pytest.MonkeyPatch,
    resnapshot: Callable[[PanelShell], Awaitable[panel_ops.PanelSnapshot]],
    finalize: Callable[[], Awaitable[None]],
) -> tuple[_CaptureShell, list[tuple[str, object]]]:
    calls: list[tuple[str, object]] = []

    async def baseline_action(
        _shell: PanelShell, snapshot: panel_ops.PanelSnapshot, action: str
    ) -> None:
        calls.append((action, snapshot.baseline))
        await finalize()

    monkeypatch.setattr(panel_ops, "snapshot_panel", resnapshot)
    monkeypatch.setattr(panel_ops, "_baseline_action", baseline_action)
    return await _connected(_CaptureShell()), calls


async def _no_finalize_problem() -> None:
    return None


@pytest.mark.parametrize(
    ("observed", "code"),
    [
        (panel_ops.PanelOpError("service_crash_looping"), "service_crash_looping"),
        (panel_ops.PanelOpError("snapshot_probe_failed"), "snapshot_probe_failed"),
        (None, "baseline_changed"),
    ],
)
async def test_capture_finalizes_baseline_before_reraising(
    monkeypatch: pytest.MonkeyPatch, observed: Exception | None, code: str
) -> None:
    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        if observed is not None:
            raise observed
        return _release_snapshot(bridge_state=(True, False))

    shell, calls = await _capture_with(monkeypatch, resnapshot, _no_finalize_problem)

    with pytest.raises(panel_ops.PanelOpError) as raised:
        await panel_ops.capture_baseline(shell, _release_snapshot())

    assert str(raised.value) == code
    assert [action for action, _ in calls] == ["finalize"]
    assert calls[0][1] == RollbackBaseline.from_dict(_CAPTURED)


async def test_capture_reports_interrupted_when_finalize_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        raise panel_ops.PanelOpError("service_crash_looping")

    async def failing() -> None:
        raise panel_ops.PanelOpError("baseline_finalize_failed")

    shell, _ = await _capture_with(monkeypatch, resnapshot, failing)

    with pytest.raises(panel_ops.PanelOpError, match="^baseline_capture_interrupted$"):
        await panel_ops.capture_baseline(shell, _release_snapshot())


async def test_capture_bounds_a_hung_finalize(monkeypatch: pytest.MonkeyPatch) -> None:
    cancelled = asyncio.Event()

    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        raise panel_ops.PanelOpError("service_crash_looping")

    async def hung() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    monkeypatch.setattr(panel_ops, "_BASELINE_FINALIZE_SECONDS", 0.01)
    shell, _ = await _capture_with(monkeypatch, resnapshot, hung)

    with pytest.raises(panel_ops.PanelOpError, match="^baseline_capture_interrupted$"):
        await panel_ops.capture_baseline(shell, _release_snapshot())
    assert cancelled.is_set()


async def test_capture_cancellation_waits_for_finalize_and_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        raise panel_ops.PanelOpError("service_crash_looping")

    async def slow() -> None:
        entered.set()
        await release.wait()

    shell, calls = await _capture_with(monkeypatch, resnapshot, slow)
    task = asyncio.create_task(panel_ops.capture_baseline(shell, _release_snapshot()))
    await entered.wait()
    task.cancel()
    await asyncio.sleep(0.01)
    assert not task.done(), "an outer cancellation must wait for the settled finalize"
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert [action for action, _ in calls] == ["finalize"]


async def test_capture_cancelled_resnapshot_still_finalizes_and_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()

    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    shell, calls = await _capture_with(monkeypatch, resnapshot, _no_finalize_problem)
    task = asyncio.create_task(panel_ops.capture_baseline(shell, _release_snapshot()))
    await entered.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert [action for action, _ in calls] == ["finalize"]


@pytest.mark.parametrize("pending_at_entry", [False, True], ids=["completion_race", "pending"])
async def test_settled_finalize_preserves_owner_cancellation(
    monkeypatch: pytest.MonkeyPatch, pending_at_entry: bool
) -> None:
    owner = asyncio.current_task()
    assert owner is not None
    shield = asyncio.shield
    finalized = asyncio.Event()

    async def finalize(
        _shell: PanelShell, _snapshot: panel_ops.PanelSnapshot, _action: str
    ) -> None:
        finalized.set()

    def cancel_at_completion(task: asyncio.Task[bool]) -> asyncio.Future[bool]:
        # Queue owner cancellation before shield's completion callback so the
        # owner resumes after the finalizer has already finished.
        task.add_done_callback(lambda _task: owner.cancel())
        return shield(task)

    monkeypatch.setattr(panel_ops, "_baseline_action", finalize)
    if pending_at_entry:
        owner.cancel()
    else:
        monkeypatch.setattr(asyncio, "shield", cancel_at_completion)
    try:
        settled, cancellation = await panel_ops._settled_finalize(
            await _connected(FakeShell()), _release_snapshot()
        )
        assert settled
        assert finalized.is_set()
        assert isinstance(cancellation, asyncio.CancelledError)
    finally:
        owner.uncancel()


async def test_settled_finalize_child_cancellation_is_cleanup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def finalize(
        _shell: PanelShell, _snapshot: panel_ops.PanelSnapshot, _action: str
    ) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(panel_ops, "_baseline_action", finalize)

    settled, cancellation = await panel_ops._settled_finalize(
        await _connected(FakeShell()), _release_snapshot()
    )

    assert not settled
    assert cancellation is None


async def test_settled_finalize_does_not_resurrect_handled_owner_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = asyncio.current_task()
    assert owner is not None

    async def finalize(
        _shell: PanelShell, _snapshot: panel_ops.PanelSnapshot, _action: str
    ) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(panel_ops, "_baseline_action", finalize)
    owner.cancel()
    try:
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass
        assert owner.cancelling() == 1

        settled, cancellation = await panel_ops._settled_finalize(
            await _connected(FakeShell()), _release_snapshot()
        )

        assert not settled
        assert cancellation is None
    finally:
        owner.uncancel()


@pytest.mark.parametrize("phase", ["resnapshot", "finalize"])
async def test_capture_cancel_plus_finalize_failure_warns_without_secrets(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, phase: str
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def resnapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        if phase == "resnapshot":
            entered.set()
            await asyncio.Event().wait()
        raise panel_ops.PanelOpError("snapshot_probe_failed: SECRET snapshot")

    async def finalize() -> None:
        if phase == "finalize":
            entered.set()
            await release.wait()
        raise panel_ops.PanelOpError("baseline_finalize_failed: SECRET finalize")

    shell, calls = await _capture_with(monkeypatch, resnapshot, finalize)
    task = asyncio.create_task(panel_ops.capture_baseline(shell, _release_snapshot()))
    await entered.wait()
    task.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task

    warnings = [record for record in caplog.records if record.name == panel_ops.__name__]
    assert [action for action, _ in calls] == ["finalize"]
    assert any("baseline_capture_interrupted" in record.getMessage() for record in warnings)
    assert all(
        "SECRET" not in record.getMessage() and record.exc_info is None for record in warnings
    )
    assert all("SECRET" not in record.getMessage() for record in caplog.records)
