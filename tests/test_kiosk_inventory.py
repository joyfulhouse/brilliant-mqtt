"""Read-only kiosk inventory (#239) against a synthetic panel tree.

These tests prove the tool's parsing, sanitization, refusal and file-access
discipline on simulated trees and on whatever host runs the suite. They prove
nothing about a real Brilliant panel's framebuffer, touchscreen or units.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from brilliant_kiosk_recovery.helper import KioskError
from brilliant_kiosk_recovery.launcher import (
    _ABI,
    INVENTORY_PREREQUISITES,
    INVENTORY_SECTIONS,
    qualify_inventory,
)

_REPOSITORY = Path(__file__).resolve().parents[1]
_SCRIPT = _REPOSITORY / "scripts/brilliant-panel/kiosk_inventory.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("kiosk_inventory", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


inventory = _load()
ARMV7 = inventory.Platform("armv7l", "little", 32, 32, "cpython-3.10")
STOCK_PID = 700
BUS_PID = 701
LIVE_ONLY = ["pixel_format", "touch_x_max", "touch_y_max"]
# Planted in files the tool must never read, or must never echo.
SECRETS = (
    "SERIAL-0123456789",
    "de:ad:be:ef:00:01",
    "192.0.2.17",
    "panel-hostname-secret",
    "TOKEN-abcdef",
    "0f0e0d0c-0b0a-4908-8706-050403020100",
    "vendor-model-x1",
)


def encode(bits: set[int], word_bits: int = 32) -> str:
    """Kernel sysfs bitmap format: hex words, most significant first, leading zeros trimmed."""
    words = max(bits) // word_bits + 1 if bits else 1
    values = [
        sum(1 << (bit % word_bits) for bit in bits if bit // word_bits == w) for w in range(words)
    ]
    return " ".join(f"{value:x}" for value in reversed(values))


def _status(uid: int) -> str:
    return (
        "Name:\tproc\nState:\tS (sleeping)\n"
        f"Uid:\t{uid}\t{uid}\t{uid}\t{uid}\nGid:\t{uid}\t{uid}\t{uid}\t{uid}\n"
        "VmRSS:\t   51234 kB\nThreads:\t7\nNoNewPrivs:\t0\nSeccomp:\t0\n"
    )


def _stat(pid: int, comm: str, start: int) -> str:
    fields = ["S"] + ["0"] * 18 + [str(start)] + ["0"] * 10
    return f"{pid} ({comm}) " + " ".join(fields) + "\n"


SHOW_STOCK = (
    "LoadState=loaded\nUnitFileState=enabled\nActiveState=active\nSubState=running\n"
    "Type=notify\nRestart=always\nRestartUSec=3s\nTimeoutStartUSec=1min\n"
    "TimeoutStopUSec=1min\nWatchdogUSec=1min\nKillMode=control-group\nNRestarts=0\n"
    f"MainPID={STOCK_PID}\nControlGroup=/system.slice/switch_ui_app.service\n"
    "Slice=system.slice\nUser=\nGroup=\nFragmentPath=/lib/systemd/system/switch_ui_app.service\n"
    "MemoryMax=infinity\nMemoryHigh=infinity\nMemoryCurrent=104857600\n"
    "TasksMax=4915\nTasksCurrent=12\nCPUQuotaPerSecUSec=infinity\nNice=0\nOOMPolicy=stop\n"
    "DevicePolicy=auto\nPrivateDevices=no\nPrivateNetwork=no\nNoNewPrivileges=no\n"
    "ProtectSystem=no\n"
)
SHOW_BUS = SHOW_STOCK.replace("switch_ui_app", "message_bus").replace(
    f"MainPID={STOCK_PID}", f"MainPID={BUS_PID}"
)
SHOW_MANAGER = "Version=247\nSystemState=running\nRuntimeWatchdogUSec=0\n"


def fake_show(
    overrides: dict[str | None, str | Exception] | None = None,
) -> Callable[[str | None, Sequence[str], float], str]:
    table: dict[str | None, str | Exception] = {
        None: SHOW_MANAGER,
        inventory.STOCK_UNIT: SHOW_STOCK,
        inventory.BUS_UNIT: SHOW_BUS,
    }
    table.update(overrides or {})

    def show(unit: str | None, properties: Sequence[str], timeout: float) -> str:
        assert 0 < timeout <= 5
        found = table.get(unit, "LoadState=not-found\nActiveState=inactive\n")
        if isinstance(found, Exception):
            raise found
        return found

    return show


def build(root: Path, *, symlinked_sysfs: bool = False) -> Path:
    """A plausible single-display ARMv7 panel tree. Values mirror the reviewed office record."""
    files: dict[str, str] = {
        "proc/self/status": _status(0),
        "proc/self/comm": "python3.10\n",
        "proc/self/stat": _stat(4321, "python3.10", 99999),
        "proc/self/cgroup": "0::/user.slice/session-1.scope\n",
        "proc/self/limits": (
            "Limit                     Soft Limit           Hard Limit           Units\n"
            "Max processes             3000                 3000                 processes\n"
            "Max open files            1024                 4096                 files\n"
        ),
        "proc/self/mountinfo": (
            "20 1 179:2 / / ro,relatime shared:1 - ext4 /dev/mmcblk0p2 ro\n"
            "21 20 179:3 / /var rw,relatime shared:2 - ext4 /dev/mmcblk0p3 rw\n"
            "22 20 0:20 / /run rw,nosuid shared:3 - tmpfs tmpfs rw,mode=755\n"
            "23 20 0:21 / /sys/fs/cgroup rw shared:4 - cgroup2 cgroup2 rw\n"
            "24 20 179:4 / /data rw shared:5 - ext4 192.0.2.17:/SERIAL-0123456789 rw\n"
        ),
        "proc/meminfo": "MemTotal:        1015000 kB\nMemAvailable:     400000 kB\n",
        "proc/sys/kernel/osrelease": "5.4.24-brilliant\n",
        "proc/sys/kernel/pid_max": "32768\n",
        "proc/sys/kernel/hostname": "panel-hostname-secret\n",
        "proc/sys/kernel/random/boot_id": "0f0e0d0c-0b0a-4908-8706-050403020100\n",
        "proc/cpuinfo": "Serial\t\t: SERIAL-0123456789\n",
        "proc/version": "Linux version 5.4 (builder@panel-hostname-secret)\n",
        "etc/hostname": "panel-hostname-secret\n",
        "sys/fs/cgroup/cgroup.controllers": "cpu memory pids\n",
        "sys/devices/system/cpu/online": "0-3\n",
        "sys/class/watchdog/watchdog0/timeout": "60\n",
        "sys/class/watchdog/watchdog0/state": "active\n",
        "sys/class/watchdog/watchdog0/identity": "vendor-model-x1\n",
        "sys/class/net/wlan0/address": "de:ad:be:ef:00:01\n",
        "sys/class/graphics/fb0/modes": "U:720x1280p-0\n",
        "sys/class/graphics/fb0/virtual_size": "720,3840\n",
        "sys/class/graphics/fb0/stride": "2880\n",
        "sys/class/graphics/fb0/bits_per_pixel": "32\n",
        "sys/class/graphics/fb0/rotate": "0\n",
        "sys/class/graphics/fb0/pan": "0,0\n",
        "sys/class/graphics/fb0/name": "vendor-model-x1 SERIAL-0123456789\n",
        "dev/fb0": "FRAMEBUFFER-CONTENT\n",
        "dev/input/event0": "EVENT-CONTENT\n",
    }
    touch = {
        "capabilities/ev": encode({0, 1, 3}),
        "capabilities/abs": encode({0, 1, 0x2F, 0x35, 0x36, 0x39}),
        "capabilities/key": encode({0x14A}),
        "properties": encode({1}),
    }
    slider = {
        "capabilities/ev": encode({0, 1}),
        "capabilities/abs": "0",
        "capabilities/key": encode({0x72, 0x73}),
        "properties": "0",
    }
    identity = {
        "name": "vendor-model-x1",
        "phys": "SERIAL-0123456789/input0",
        "uniq": "de:ad:be:ef:00:01",
        "id/vendor": "vendor-model-x1",
        "id/product": "SERIAL-0123456789",
        "id/bustype": "0018",
    }
    for index, caps in enumerate((touch, slider)):
        for name, value in {**caps, **identity}.items():
            files[f"sys/class/input/event{index}/device/{name}"] = value + "\n"
    for pid, unit, comm in (
        (STOCK_PID, "switch_ui_app", "switch_ui_app"),
        (BUS_PID, "message_bus", "message_bus"),
    ):
        files[f"proc/{pid}/status"] = _status(0)
        files[f"proc/{pid}/comm"] = comm + "\n"
        files[f"proc/{pid}/stat"] = _stat(pid, comm, 1234)
        files[f"proc/{pid}/cgroup"] = f"0::/system.slice/{unit}.service\n"
        files[f"proc/{pid}/environ"] = "MQTT_PASSWORD=TOKEN-abcdef\0"
        files[f"proc/{pid}/cmdline"] = "app\0--token\0TOKEN-abcdef\0"
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    for directory in (
        "var",
        "run",
        "sys/fs/cgroup/system.slice/switch_ui_app.service",
        "sys/fs/cgroup/system.slice/message_bus.service",
        "sys/fs/cgroup/user.slice/session-1.scope",
    ):
        (root / directory).mkdir(parents=True, exist_ok=True)
    if symlinked_sysfs:
        # Real sysfs class entries are symlinks into /sys/devices.
        target = root / "sys/devices/platform/display/graphics/fb0"
        target.parent.mkdir(parents=True)
        (root / "sys/class/graphics/fb0").rename(target)
        (root / "sys/class/graphics/fb0").symlink_to("../../devices/platform/display/graphics/fb0")
    return root


def collect(root: Path, show: Any = None, **kwargs: Any) -> dict[str, Any]:
    report = inventory.Inventory(str(root), show or fake_show(), ARMV7, **kwargs).collect()
    assert isinstance(report, dict)
    text = json.dumps(report, sort_keys=True)
    assert json.loads(text) == report
    assert report["eligible"] is False
    assert set(report) == set(inventory.SECTIONS)
    return report


def _consume(report: dict[str, Any]) -> dict[str, Any]:
    raw = json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    result = qualify_inventory(raw)
    assert result["eligible"] is False
    return result


# -- present ------------------------------------------------------------------------


def test_matching_panel_tree_is_still_not_eligible(tmp_path: Path) -> None:
    report = collect(build(tmp_path, symlinked_sysfs=True))
    expected = dict(_ABI)
    for key in LIVE_ONLY:
        expected[key] = None
    assert report["abi"] == expected
    assert report["prerequisites"] == {
        "single_framebuffer": True,
        "single_direct_multitouch": True,
        "stock_unit_loaded": True,
        "stock_main_process_in_unit_cgroup": True,
        "message_bus_active": True,
        "kiosk_units_absent": True,
        "rescue_only_private": False,
        "var_persistent_writable": True,
        "cgroup_v2": True,
        "hardware_watchdog_present": True,
    }
    assert report["input"]["count"] == 2 and report["input"]["direct_multitouch"] == 1
    assert report["input"]["nodes"]["event1"]["direct"] is False
    assert report["processes"][inventory.STOCK_UNIT]["cgroup_owner"] == [
        os.getuid(),
        os.getgid(),
    ]
    assert report["units"]["brilliant-kiosk-rescue.service"]["properties"] == {
        "LoadState": "not-found"
    }
    assert report["mounts"]["/data"] == {
        "mount_point": "/data",
        "fstype": "ext4",
        "read_only": False,
    }
    assert report["mounts"]["/tmp"]["mount_point"] == "/"
    assert report["limits"]["open_files"] == [1024, 4096]
    assert report["limits"]["cpus_online"] == 4
    # Nothing is provisioned, so the recovery layout is explicitly missing.
    assert report["unknown"] == {f"recovery.{name}": "missing" for name in inventory.RECOVERY}
    assert all(report["recovery"][name] is None for name in inventory.RECOVERY)
    result = _consume(report)
    assert result == {
        "eligible": False,
        "abi_match": False,
        "mismatch": [],
        "unknown": LIVE_ONLY,
        "unmet": ["rescue_only_private"],
        "unconfirmed": [],
        "missing": [
            "reviewed_profile",
            "independent_runtime",
            "rescue_proof",
            "stock_proof",
            "live_display_and_touch_measurement",
        ],
    }


def test_identifiers_and_secrets_are_never_emitted(tmp_path: Path) -> None:
    root = build(tmp_path)
    show = fake_show(
        {
            inventory.STOCK_UNIT: SHOW_STOCK.replace(
                "FragmentPath=/lib/systemd/system/switch_ui_app.service",
                "FragmentPath=/etc/192.0.2.17/switch_ui_app.service",
            )
        }
    )
    report = collect(root, show)
    text = json.dumps(report)
    for secret in SECRETS:
        assert secret not in text
    assert report["unknown"]["units.switch_ui_app.service.FragmentPath"] == "malformed"


def test_unit_allowlist_covers_every_repository_unit() -> None:
    names = {path.name for path in (_REPOSITORY / "deploy").glob("*.service")}
    names |= {path.name.removesuffix(".in") for path in (_REPOSITORY / "deploy/kiosk").glob("*.in")}
    assert names <= set(inventory.UNITS)
    assert inventory.UNITS[inventory.STOCK_UNIT] == "stock_ui"
    assert set(inventory.UNITS) - names == {inventory.STOCK_UNIT, inventory.BUS_UNIT}


def test_schema_constants_match_the_launcher() -> None:
    assert tuple(inventory.ABI_KEYS) == tuple(_ABI)
    assert tuple(inventory.SECTIONS) == INVENTORY_SECTIONS
    assert tuple(inventory.PREREQUISITES) == INVENTORY_PREREQUISITES


# -- missing ------------------------------------------------------------------------


def test_empty_tree_reports_explicit_unknowns(tmp_path: Path) -> None:
    report = collect(
        tmp_path,
        fake_show(dict.fromkeys([None, *inventory.UNITS], inventory.Unknown("missing"))),
    )
    assert set(report["abi"]) == set(_ABI)
    assert report["abi"]["width"] is None and report["abi"]["stock_unit"] is None
    assert report["prerequisites"]["kiosk_units_absent"] is None
    assert report["prerequisites"]["stock_unit_loaded"] is None
    assert report["prerequisites"]["rescue_only_private"] is False
    assert report["prerequisites"]["cgroup_v2"] is False
    assert report["unknown"]["display.nodes"] == "missing"
    assert report["unknown"]["units.switch_ui_app.service"] == "missing"
    assert report["unknown"]["processes.self.status"] == "missing"
    result = _consume(report)
    assert result["abi_match"] is False and "width" in result["unknown"]
    assert "stock_unit_loaded" in result["unconfirmed"]


@pytest.mark.parametrize("reason", ["timeout", "unavailable"])
def test_failed_systemctl_is_unknown_not_absent(tmp_path: Path, reason: str) -> None:
    failure = inventory.Unknown(reason)
    show = fake_show(
        dict.fromkeys(inventory.KIOSK_UNITS, failure) | {inventory.STOCK_UNIT: failure}
    )
    report = collect(build(tmp_path), show)
    assert report["prerequisites"]["kiosk_units_absent"] is None
    assert report["prerequisites"]["stock_unit_loaded"] is None
    assert report["units"][inventory.KIOSK_UNITS[0]]["properties"] == {}
    assert report["unknown"][f"units.{inventory.KIOSK_UNITS[0]}"] == reason


def test_systemctl_budget_is_bounded(tmp_path: Path) -> None:
    now = [0.0]
    calls: list[str | None] = []

    def slow(unit: str | None, properties: Sequence[str], timeout: float) -> str:
        calls.append(unit)
        now[0] += 5.0
        return "LoadState=not-found\n"

    report = collect(build(tmp_path), slow, clock=lambda: now[0])
    assert len(calls) == 6
    assert report["unknown"][f"units.{inventory.KIOSK_UNITS[1]}"] == "timeout"
    assert report["prerequisites"]["kiosk_units_absent"] is None


def test_missing_properties_are_explicit(tmp_path: Path) -> None:
    show = fake_show({inventory.STOCK_UNIT: "LoadState=loaded\nActiveState=active\n"})
    report = collect(build(tmp_path), show)
    stock = report["units"][inventory.STOCK_UNIT]["properties"]
    assert stock["NRestarts"] is None and stock["ActiveState"] == "active"
    assert report["unknown"]["units.switch_ui_app.service.NRestarts"] == "missing"
    assert (
        report["abi"]["NRestarts"] is None and report["abi"]["stock_unit"] == inventory.STOCK_UNIT
    )
    assert "stock_main_process_in_unit_cgroup" in _consume(report)["unconfirmed"]


# -- permission denied --------------------------------------------------------------


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses file modes")
def test_permission_denied_is_explicit(tmp_path: Path) -> None:
    root = build(tmp_path)
    (root / f"proc/{STOCK_PID}/status").chmod(0)
    (root / "sys/class/graphics/fb0/stride").chmod(0)
    (root / "sys/class/input").chmod(0)
    try:
        report = collect(root)
    finally:
        (root / "sys/class/input").chmod(0o755)
    unknown = report["unknown"]
    assert unknown[f"processes.{inventory.STOCK_UNIT}.status"] == "permission_denied"
    assert unknown["display.fb0.stride"] == "permission_denied"
    assert unknown["input.nodes"] == "permission_denied"
    assert report["abi"]["stride"] is None
    assert report["prerequisites"]["single_direct_multitouch"] is None
    assert "stride" in _consume(report)["unknown"]


# -- malformed ----------------------------------------------------------------------


def test_malformed_inputs_become_unknown(tmp_path: Path) -> None:
    root = build(tmp_path)
    garbage = {
        "sys/class/graphics/fb0/virtual_size": "720x3840\n",
        "sys/class/graphics/fb0/modes": "720 by 1280\n",
        "sys/class/graphics/fb0/rotate": "7\n",
        "sys/class/graphics/fb0/pan": "\n",
        "sys/class/input/event0/device/capabilities/abs": "zz 10\n",
        "sys/class/input/event0/device/properties": "1ffffffff\n",
        f"proc/{STOCK_PID}/stat": "garbage\n",
        f"proc/{STOCK_PID}/comm": "de:ad:be:ef:00:01\n",
        f"proc/{STOCK_PID}/cgroup": "0::/system.slice/a b\n",
        "proc/meminfo": "MemTotal: lots\n",
        "proc/self/mountinfo": "no separator here\n",
        "sys/devices/system/cpu/online": "\xff\n",
        "sys/class/watchdog/watchdog0/timeout": "1\n2\n",
    }
    for name, text in garbage.items():
        (root / name).write_text(text, encoding="latin-1")
    big = root / "proc/sys/kernel/osrelease"
    big.write_text("5" * 20000)
    show = fake_show(
        {
            inventory.STOCK_UNIT: SHOW_STOCK.replace("RestartUSec=3s", "RestartUSec=3 fortnights"),
            inventory.BUS_UNIT: SHOW_BUS + "ActiveState=inactive\n",
            None: "Version=247\nHostname=panel-hostname-secret\n",
            inventory.KIOSK_UNITS[0]: "garbage without equals\n",
        }
    )
    report = collect(root, show)
    unknown = report["unknown"]
    for key, reason in {
        "display.fb0.virtual_size": "malformed",
        "display.fb0.mode": "malformed",
        "display.fb0.rotate": "malformed",
        "display.fb0.pan": "empty",
        "input.event0.abs": "malformed",
        "input.event0.properties": "malformed",
        f"processes.{inventory.STOCK_UNIT}.starttime_ticks": "malformed",
        f"processes.{inventory.STOCK_UNIT}.comm": "malformed",
        f"processes.{inventory.STOCK_UNIT}.cgroup": "malformed",
        "limits.mem_total_kib": "malformed",
        "mounts": "malformed",
        "limits.cpus_online": "malformed",
        "watchdog.watchdog0.timeout": "malformed",
        "kernel.release": "too_large",
        "units.switch_ui_app.service.RestartUSec": "malformed",
        f"units.{inventory.BUS_UNIT}": "malformed",
        "manager": "malformed",
        f"units.{inventory.KIOSK_UNITS[0]}": "malformed",
    }.items():
        assert unknown[key] == reason, key
    assert report["abi"]["RestartUSec"] is None and report["abi"]["width"] is None
    assert report["prerequisites"]["single_direct_multitouch"] is None
    assert report["prerequisites"]["message_bus_active"] is None
    assert report["prerequisites"]["kiosk_units_absent"] is None
    assert "panel-hostname-secret" not in json.dumps(report)
    _consume(report)


def test_device_shaped_entries_are_refused_unopened(tmp_path: Path) -> None:
    root = build(tmp_path)
    stride = root / "sys/class/graphics/fb0/stride"
    stride.unlink()
    stride.symlink_to(root / "dev/fb0")
    ev = root / "sys/class/input/event0/device/capabilities/ev"
    ev.unlink()
    ev.mkdir()
    escaped = root / "sys/class/graphics/fb0/pan"
    escaped.unlink()
    (root / "sys/class/graphics/fb0").rename(root / "dev/fbdir")
    (root / "sys/class/graphics/fb0").symlink_to(root / "dev/fbdir")
    (root / "dev/fbdir/pan").write_text("0,0\n")
    report = collect(root)
    assert report["unknown"]["display.fb0.stride"] == "not_regular"
    assert report["unknown"]["display.fb0.pan"] == "not_regular"
    assert report["unknown"]["input.event0.ev"] == "not_regular"


# -- parsing units ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("3s", 3000000),
        ("1min", 60000000),
        ("1min 30s", 90000000),
        ("100ms", 100000),
        ("1.5s", 1500000),
        ("250us", 250),
        ("3000000", 3000000),
        ("0", 0),
        ("infinity", "infinity"),
    ],
)
def test_time_spans_normalize_to_microseconds(text: str, value: object) -> None:
    assert inventory.parse_usec(text) == value


@pytest.mark.parametrize("text", ["", "s", "1 min", "-1s", "3 s", "1min  30s", "1e3s"])
def test_bad_time_spans_are_malformed(text: str) -> None:
    with pytest.raises(inventory.Unknown):
        inventory.parse_usec(text)


def test_bitmaps_follow_kernel_word_order() -> None:
    assert inventory.bitmap("2608000 3", 32) == {0, 1, 47, 53, 54, 57}
    assert inventory.bitmap("260800000000003", 64) == {0, 1, 47, 53, 54, 57}
    assert inventory.bitmap(encode({330}), 32) == {330}
    with pytest.raises(inventory.Unknown):
        inventory.bitmap("260800000000003", 32)


def test_show_output_is_restricted_to_requested_keys() -> None:
    parsers = {"LoadState": str, "MainPID": str}
    assert inventory.parse_show("LoadState=loaded\nMainPID=5\n", parsers) == {
        "LoadState": "loaded",
        "MainPID": "5",
    }
    for text in ("LoadState=a\nLoadState=b\n", "Environment=SECRET=1\n", "LoadState\n"):
        with pytest.raises(inventory.Unknown):
            inventory.parse_show(text, parsers)


def test_systemctl_runner_is_fixed_bounded_and_fails_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[dict[str, Any]] = []

    def run(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        seen.append({"argv": argv, **kwargs})
        return subprocess.CompletedProcess(argv, 1, b"", b"denied")

    monkeypatch.setattr(inventory.subprocess, "run", run)
    assert inventory._SYSTEMCTL == ("/usr/bin/systemctl", "/bin/systemctl")
    monkeypatch.setattr(inventory, "_SYSTEMCTL", ("/nonexistent/systemctl", sys.executable))
    with pytest.raises(inventory.Unknown) as failed:
        inventory.systemctl_show("switch_ui_app.service", ("LoadState", "MainPID"), 5.0)
    assert failed.value.reason == "unavailable"
    call = seen[0]
    assert call["argv"][1:] == [
        "show",
        "--no-pager",
        "--property=LoadState,MainPID",
        "--",
        "switch_ui_app.service",
    ]
    assert call["argv"][0] == sys.executable
    assert call["input"] == b"" and call["timeout"] == 5.0 and call["check"] is False
    assert call["env"] == inventory._SHOW_ENV and "stdin" not in call

    def hang(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

    monkeypatch.setattr(inventory.subprocess, "run", hang)
    with pytest.raises(inventory.Unknown) as timed_out:
        inventory.systemctl_show(None, ("Version",), 1.0)
    assert timed_out.value.reason == "timeout"


# -- file-access audit --------------------------------------------------------------

_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
_FORBIDDEN_EVENTS = ("os.", "shutil.", "socket.", "ctypes.", "fcntl.", "mmap.", "subprocess.")
_ALLOWED_EVENTS = {"os.listdir", "os.scandir"}
_NEVER_READ = (
    "/environ",
    "/cmdline",
    "/name",
    "/phys",
    "/uniq",
    "/id/",
    "/identity",
    "hostname",
    "/cpuinfo",
    "boot_id",
    "/proc/version",
    "/sys/class/net",
    "/fd/",
)

_AUDIT_CHILD = r"""
import importlib.util, json, os, stat, subprocess, sys
script, mode, root = sys.argv[1:4]
spec = importlib.util.spec_from_file_location("kiosk_inventory", script)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
events = []
recording = [True]

def hook(event, args):
    if not recording[0]:
        return
    if event == "open":
        path, mode, flags = args
        # Popen wraps the write end of its empty stdin pipe as a binary stream.
        if (isinstance(path, int) and mode == "w"
                and sys._getframe(1).f_code is subprocess.Popen.__init__.__code__
                and stat.S_ISFIFO(os.fstat(path).st_mode)):
            events.append(["stdin_pipe", path, flags])
            return
        events.append([event, os.fsdecode(path) if isinstance(path, (str, bytes)) else repr(path),
                       flags if isinstance(flags, int) else -1])
    elif event == "subprocess.Popen":
        events.append([event, os.fsdecode(args[0]), [os.fsdecode(a) for a in args[1]]])
    elif event in ("os.listdir", "os.scandir"):
        events.append([event, os.fsdecode(args[0]), 0])
    elif not event.startswith(("object.", "sys.", "code.", "import", "compile", "exec")):
        events.append([event, repr(args)[:200], 0])

if mode == "pipes":
    sys.addaudithook(hook)
    subprocess.run([sys.executable, "-ISB", "-c", "pass"], input=b"", check=True)
    report = {"eligible": False}
elif mode == "fake":
    def show(unit, properties, timeout):
        if unit == "switch_ui_app.service":
            return ("LoadState=loaded\nMainPID=700\n"
                    "ControlGroup=/system.slice/switch_ui_app.service\n")
        return "LoadState=not-found\n"
    platform = module.Platform("armv7l", "little", 32, 32, "cpython-3.10")
    sys.addaudithook(hook)
    report = module.Inventory(root, show, platform).collect()
else:
    source = open(script, "rb").read()
    code = compile(source, "<stdin>", "exec")
    sys.argv = ["-", "--local-inventory"]
    sys.addaudithook(hook)
    import io
    buffer = io.StringIO()
    real = sys.stdout
    sys.stdout = buffer
    try:
        exec(code, {"__name__": "__main__"})
    except SystemExit as done:
        assert done.code == 0, done.code
    finally:
        sys.stdout = real
    report = json.loads(buffer.getvalue())
recording[0] = False
print(json.dumps({"events": events, "eligible": report["eligible"]}))
"""


def _audit(mode: str, root: Path | str) -> list[list[Any]]:
    proc = subprocess.run(
        [sys.executable, "-ISB", "-c", _AUDIT_CHILD, str(_SCRIPT), mode, str(root)],
        capture_output=True,
        timeout=120,
        check=False,
        cwd=_REPOSITORY,
    )
    assert proc.returncode == 0, proc.stderr.decode()
    result = json.loads(proc.stdout)
    assert result["eligible"] is False
    events = result["events"]
    assert isinstance(events, list)
    return events


def _check_read_only(events: list[list[Any]], root: str) -> list[str]:
    opened: list[str] = []
    pending_stdin = False
    for event, target, detail in events:
        if event == "open":
            assert detail != -1 and detail & _WRITE_FLAGS == 0, (target, detail)
            opened.append(target)
        elif event == "stdin_pipe":
            assert not pending_stdin
            pending_stdin = True
        elif event == "subprocess.Popen":
            pending_stdin = False
            assert target in ("/usr/bin/systemctl", "/bin/systemctl"), target
            assert detail[1:4] == ["show", "--no-pager", detail[3]], detail
            assert detail[3].startswith("--property=")
        elif event in _ALLOWED_EVENTS:
            assert not target.startswith(root.rstrip("/") + "/dev"), target
        else:
            assert not event.startswith(_FORBIDDEN_EVENTS), (event, target)
    assert not pending_stdin
    for path in opened:
        relative = path[len(root.rstrip("/")) :] if path.startswith(root) else path
        assert not relative.startswith("/dev"), path
        for fragment in _NEVER_READ:
            assert fragment not in relative, path
    return opened


def test_audit_distinguishes_empty_stdin_pipe_from_file_writes() -> None:
    events = _audit("pipes", "/")
    pipes = [event for event in events if event[0] == "stdin_pipe"]
    assert len(pipes) == 1
    show = [
        "subprocess.Popen",
        "/bin/systemctl",
        ["systemctl", "show", "--no-pager", "--property=MainPID"],
    ]
    assert _check_read_only([*pipes, show], "/") == []
    with pytest.raises(AssertionError):
        _check_read_only([*pipes, show, ["open", "4", os.O_WRONLY]], "/")
    with pytest.raises(AssertionError):
        _check_read_only([*pipes, show, ["open", "/tmp/output", os.O_RDWR]], "/")


def test_audit_fake_tree_reads_only_proc_and_sys(tmp_path: Path) -> None:
    root = build(tmp_path / "panel", symlinked_sysfs=True)
    real = os.path.realpath(root)
    events = _audit("fake", root)
    opened = _check_read_only(events, real)
    assert opened, "nothing was read"
    for path in opened:
        assert path.startswith((real + "/proc/", real + "/sys/")), path
    assert not any(event == "subprocess.Popen" for event, *_ in events)
    assert f"{real}/proc/{STOCK_PID}/status" in opened
    assert f"{real}/sys/class/input/event0/device/capabilities/abs" in opened


def test_audit_documented_entry_point_on_this_host() -> None:
    """The real entry point on whatever host runs the suite. Host facts are not asserted."""
    events = _audit("main", "/")
    opened = _check_read_only(events, "/")
    assert any(path == "/proc/self/status" for path in opened)
    for event, target, _ in events:
        if event in _ALLOWED_EVENTS:
            assert target.startswith(("/sys/class/", "/sys/fs/")), target


# -- documented invocation ----------------------------------------------------------


def test_documented_invocation_emits_sanitized_report() -> None:
    proc = subprocess.run(
        [sys.executable, "-ISB", "-", "--local-inventory"],
        input=_SCRIPT.read_bytes(),
        capture_output=True,
        timeout=120,
        check=False,
        cwd="/",
    )
    assert proc.returncode == 0, proc.stderr.decode()
    report = json.loads(proc.stdout)
    assert set(report) == set(inventory.SECTIONS) and report["eligible"] is False
    assert len(proc.stdout) <= 65536
    _consume(report)


@pytest.mark.parametrize(
    ("flags", "args"),
    [
        (["-ISB"], []),
        (["-ISB"], ["--local-inventory", "/"]),
        (["-ISB"], ["--root=/tmp"]),
        (["-IS"], ["--local-inventory"]),
        (["-SB"], ["--local-inventory"]),
        (["-IB"], ["--local-inventory"]),
    ],
)
def test_other_invocations_are_refused(flags: list[str], args: list[str]) -> None:
    proc = subprocess.run(
        [sys.executable, *flags, "-", *args],
        input=_SCRIPT.read_bytes(),
        capture_output=True,
        timeout=30,
        check=False,
        cwd="/",
    )
    assert proc.returncode == 2 and proc.stdout == b""
    assert b"--local-inventory" in proc.stderr


def test_report_stays_within_the_launcher_bound(tmp_path: Path) -> None:
    root = build(tmp_path)
    for index in range(2, 32):
        for name, value in {
            "capabilities/ev": encode({0, 1, 3}),
            "capabilities/abs": "zz",
            "capabilities/key": encode(set(range(0x100, 0x300))),
            "properties": "0",
        }.items():
            path = root / f"sys/class/input/event{index}/device/{name}"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(value + "\n")
    report = collect(root, fake_show(dict.fromkeys(inventory.UNITS, "LoadState=loaded\n")))
    raw = json.dumps(report, sort_keys=True, separators=(",", ":")).encode()
    assert 16384 < len(raw) <= 65536
    _consume(report)
    (root / "sys/class/input/event32/device").mkdir(parents=True)
    assert collect(root)["unknown"]["input.nodes"] == "too_many"


# -- launcher consumption -----------------------------------------------------------


def _valid(tmp_path: Path) -> dict[str, Any]:
    return collect(build(tmp_path))


def test_launcher_rejects_claimed_eligibility_and_shape_drift(tmp_path: Path) -> None:
    base = _valid(tmp_path)
    variants: list[dict[str, Any]] = [
        base | {"eligible": True},
        base | {"schema": "brilliant-kiosk-local-inventory/2"},
        base | {"extra": 1},
        {key: value for key, value in base.items() if key != "units"},
        base | {"abi": base["abi"] | {"unexpected": 1}},
        base | {"abi": {key: value for key, value in base["abi"].items() if key != "width"}},
        base | {"prerequisites": base["prerequisites"] | {"single_framebuffer": "yes"}},
        base | {"prerequisites": base["prerequisites"] | {"grant": True}},
        base | {"unknown": {"a": 1}},
        base | {"units": []},
    ]
    for variant in variants:
        with pytest.raises(KioskError):
            qualify_inventory(json.dumps(variant).encode())
    for raw in (b"", b"{" * 65537, b'{"schema":1,"schema":1}', b"[]"):
        with pytest.raises((KioskError, ValueError)):
            qualify_inventory(raw)


def test_launcher_reports_value_mismatch_without_values(tmp_path: Path) -> None:
    base = _valid(tmp_path)
    abi = base["abi"] | {"stride": 3072, "NRestarts": 2, "RestartUSec": "infinity"}
    result = qualify_inventory(json.dumps(base | {"abi": abi}).encode())
    assert result["mismatch"] == ["stride", "RestartUSec", "NRestarts"]
    assert result["eligible"] is False and result["abi_match"] is False
    assert "3072" not in json.dumps(result)


def test_missing_systemctl_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(inventory, "_SYSTEMCTL", ("/nonexistent/systemctl",))
    with pytest.raises(inventory.Unknown) as missing:
        inventory.systemctl_show(None, ("Version",), 1.0)
    assert missing.value.reason == "missing"


@pytest.mark.parametrize("name", ["kiosk", "kiosk-rescue"])
def test_sealed_images_consume_inventory_as_data_only(tmp_path: Path, name: str) -> None:
    from brilliant_kiosk_recovery.launcher_build import assemble

    assemble(tmp_path / "images")
    raw = json.dumps(_valid(tmp_path / "tree"), sort_keys=True).encode()
    proc = subprocess.run(
        [sys.executable, "-IS", str(tmp_path / "images" / name), "qualify-inventory"],
        input=raw,
        capture_output=True,
        timeout=30,
        check=False,
        cwd=tmp_path,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == qualify_inventory(raw)
    claimed = json.dumps(json.loads(raw) | {"eligible": True}).encode()
    proc = subprocess.run(
        [sys.executable, "-IS", str(tmp_path / "images" / name), "qualify-inventory"],
        input=claimed,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 1 and not proc.stdout
