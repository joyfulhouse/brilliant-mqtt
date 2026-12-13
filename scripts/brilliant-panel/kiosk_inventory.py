"""Read-only local kiosk inventory for a Brilliant panel (#239). Never a grant.

Run by a trusted operator on the panel, with the source on stdin and nothing
else to choose::

    /usr/bin/python3.10 -ISB - --local-inventory < scripts/brilliant-panel/kiosk_inventory.py

Standalone and stdlib-only (Python 3.10). There is no installer, no root
override, no network use and no path taken from arguments or the environment.
The only reads are

* a fixed allowlist of ``systemctl show`` properties for the stock UI, the
  message bus and the fixed ``brilliant-*`` units (stdin is an empty pipe, the
  environment is fixed and every call is bounded),
* ``/proc`` status, stat, comm and cgroup of those units' main processes and of
  this process (never ``cmdline``, ``environ`` or file descriptors),
* framebuffer geometry and input capability bitmaps from sysfs only. Device
  ``name``, ``phys``, ``uniq``, ``id/*`` and framebuffer ``name`` are never read.
  ``/dev`` is never opened, listed or stat'ed and no input event is read,
* metadata (``lstat``) of the fixed recovery directories, fixed mount points
  from ``mountinfo`` without their sources, cgroup controllers, memory, CPU,
  watchdog and resource limits.

Every opened file is first ``lstat``-checked to be a regular file that resolves
inside ``/proc`` or ``/sys``, then opened ``O_RDONLY | O_NOFOLLOW`` and
re-checked. Hostnames, addresses, serials, MACs, tokens, boot identifiers,
command lines and environment values are never read or emitted. The output is
sanitized JSON with explicit unknowns and ``eligible: false`` always.
"""

from __future__ import annotations

import functools
import json
import os
import re
import stat
import struct
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TypeVar

SCHEMA = "brilliant-kiosk-local-inventory/1"
STOCK_UNIT = "switch_ui_app.service"
BUS_UNIT = "message_bus.service"
KIOSK_UNITS = ("brilliant-kiosk-helper.service", "brilliant-kiosk-rescue.service")
UNITS: dict[str, str] = {
    STOCK_UNIT: "stock_ui",
    BUS_UNIT: "protected",
    "brilliant-mqtt.service": "protected",
    "brilliant-mqtt-release.service": "protected",
    "brilliant-bus-watchdog.service": "protected",
    "brilliant-bus-watchdog-release.service": "protected",
    "brilliant-wifi-watchdog.service": "protected",
    "brilliant-wifi-watchdog-release.service": "protected",
    "brilliant-hue-ca.service": "protected",
    "brilliant-ha-mirror.service": "protected",
    "brilliant-voice.service": "protected",
    "brilliant-vc-session.service": "protected",
    "brilliant-vc-pilot.service": "protected",
    KIOSK_UNITS[0]: "kiosk_worker",
    KIOSK_UNITS[1]: "kiosk_rescue",
}
RECOVERY = {
    "root": "/var/lib/brilliant-plugin-recovery",
    "rescue_only": "/var/lib/brilliant-plugin-recovery/rescue-only",
    "system": "/var/lib/brilliant-plugin-recovery/system",
    "helper_runtime": "/var/lib/brilliant-plugin-recovery/helper-runtime",
    "rescue_runtime": "/var/lib/brilliant-plugin-recovery/rescue-runtime",
    "runtime": "/run/brilliant-kiosk-recovery",
}
MOUNTS = ("/", "/data", "/run", "/sys/fs/cgroup", "/tmp", "/var")
ABI_KEYS = (
    "schema",
    "architecture",
    "byteorder",
    "pointer_bits",
    "python",
    "input_event_bytes",
    "width",
    "height",
    "virtual_width",
    "virtual_height",
    "stride",
    "pixel_format",
    "rotation",
    "xoffset",
    "yoffset",
    "touch_x_max",
    "touch_y_max",
    "stock_unit",
    "UnitFileState",
    "ActiveState",
    "SubState",
    "Type",
    "Restart",
    "RestartUSec",
    "TimeoutStartUSec",
    "TimeoutStopUSec",
    "WatchdogUSec",
    "KillMode",
    "NRestarts",
)
PREREQUISITES = (
    "single_framebuffer",
    "single_direct_multitouch",
    "stock_unit_loaded",
    "stock_main_process_in_unit_cgroup",
    "message_bus_active",
    "kiosk_units_absent",
    "rescue_only_private",
    "var_persistent_writable",
    "cgroup_v2",
    "hardware_watchdog_present",
)
NOT_MEASURED = (
    "pixel_format",
    "touch_x_max",
    "touch_y_max",
    "device_node_ownership",
    "display_and_touch_exclusivity",
    "boot_and_firmware_identity",
    "rescue_and_worker_identities",
    "stock_restore_and_respawn",
    "offline_wired_control",
)
SECTIONS = (
    "schema",
    "eligible",
    "evidence",
    "not_measured",
    "host",
    "abi",
    "prerequisites",
    "manager",
    "units",
    "processes",
    "display",
    "input",
    "recovery",
    "mounts",
    "cgroup",
    "limits",
    "watchdog",
    "kernel",
    "unknown",
)

_READ_LIMIT = 16384
_MOUNTINFO_LIMIT = 131072
_SHOW_LIMIT = 65536
_SHOW_TIMEOUT = 5.0
_SHOW_BUDGET = 30.0
_MAX_FRAMEBUFFERS = 8
_MAX_INPUTS = 32
_MAX_WATCHDOGS = 4
_SYSTEMCTL = ("/usr/bin/systemctl", "/bin/systemctl")
_SHOW_ENV = {"LC_ALL": "C", "PATH": "/usr/bin:/bin", "SYSTEMD_PAGER": "", "SYSTEMD_COLORS": "0"}

_ENUM = re.compile(r"[a-z0-9][a-z0-9_.+-]{0,63}")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,31}")
_UNIT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,127}")
_PATH = re.compile(r"/[A-Za-z0-9_.@/-]{0,255}")
_VERSION = re.compile(r"[0-9][0-9A-Za-z.~+_-]{0,31}")
_COMM = re.compile(r"[A-Za-z0-9_.@+-]{1,15}")
_HEX = re.compile(r"[0-9a-f]{1,16}")
_INT = re.compile(r"-?[0-9]{1,20}")
_SPAN = re.compile(r"([0-9]{1,12})(?:\.([0-9]{1,6}))?(us|µs|μs|ms|s|min|h|d|w)")
_SPAN_UNITS = {
    "us": 1,
    "µs": 1,
    "μs": 1,
    "ms": 1000,
    "s": 1000000,
    "min": 60000000,
    "h": 3600000000,
    "d": 86400000000,
    "w": 604800000000,
}
_MAC = re.compile(r"(?i)\b[0-9a-f]{2}(?:[:-][0-9a-f]{2}){5}\b")
_IPV4 = re.compile(r"\b[0-9]{1,3}(?:\.[0-9]{1,3}){3}\b")
_U64_MAX = 2**64 - 1

# Linux input event codes (uapi/linux/input-event-codes.h).
_EV_KEY, _EV_ABS = 1, 3
_BTN_TOUCH = 0x14A
_ABS_MT_SLOT, _ABS_MT_POSITION_X, _ABS_MT_POSITION_Y, _ABS_MT_TRACKING_ID = 0x2F, 0x35, 0x36, 0x39
_INPUT_PROP_DIRECT = 1

T = TypeVar("T")


class Unknown(Exception):
    """A fact could not be observed. The reason is a fixed, non-identifying word."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Platform:
    """Facts about the interpreter that runs this tool, not the display or touch path."""

    machine: str
    byteorder: str
    pointer_bits: int
    long_bits: int
    python: str

    @classmethod
    def current(cls) -> Platform:
        return cls(
            os.uname().machine,
            sys.byteorder,
            struct.calcsize("P") * 8,
            struct.calcsize("l") * 8,
            f"{sys.implementation.name}-{sys.version_info[0]}.{sys.version_info[1]}",
        )


Show = Callable[[str | None, Sequence[str], float], str]


def systemctl_show(unit: str | None, properties: Sequence[str], timeout: float) -> str:
    """Run ``systemctl show`` for one fixed unit (or the manager) and fixed properties."""
    executable = None
    for candidate in _SYSTEMCTL:
        try:
            if stat.S_ISREG(os.stat(candidate).st_mode):
                executable = candidate
                break
        except OSError:
            continue
    if executable is None:
        raise Unknown("missing")
    argv = [executable, "show", "--no-pager", "--property=" + ",".join(properties)]
    if unit is not None:
        argv += ["--", unit]
    try:
        result = subprocess.run(
            argv,
            input=b"",
            capture_output=True,
            env=_SHOW_ENV,
            timeout=timeout,
            check=False,
            close_fds=True,
        )
    except subprocess.TimeoutExpired as error:
        raise Unknown("timeout") from error
    except OSError as error:
        raise Unknown("unavailable") from error
    if result.returncode != 0:
        raise Unknown("unavailable")
    if len(result.stdout) > _SHOW_LIMIT:
        raise Unknown("too_large")
    try:
        return result.stdout.decode("utf-8")
    except UnicodeDecodeError as error:
        raise Unknown("malformed") from error


def _safe(value: str, pattern: re.Pattern[str], *, empty: bool = False) -> str:
    if value == "" and empty:
        return value
    if pattern.fullmatch(value) is None or _MAC.search(value) or _IPV4.search(value):
        raise Unknown("malformed")
    return value


def _int(value: str, low: int = 0, high: int = _U64_MAX) -> int:
    if _INT.fullmatch(value) is None:
        raise Unknown("malformed")
    number = int(value)
    if not low <= number <= high:
        raise Unknown("malformed")
    return number


def parse_usec(value: str) -> int | str:
    """systemd time span (``3s``, ``1min 30s``, ``100ms``, raw microseconds) to microseconds."""
    if value == "infinity":
        return value
    if _INT.fullmatch(value):
        return _int(value)
    total = 0
    for part in value.split(" "):
        match = _SPAN.fullmatch(part)
        if match is None:
            raise Unknown("malformed")
        whole, fraction, unit = match.groups()
        scale = _SPAN_UNITS[unit]
        total += int(whole) * scale + int((fraction or "").ljust(6, "0")) * scale // 1000000
    if not value or total > _U64_MAX:
        raise Unknown("malformed")
    return total


def _quantity(value: str) -> int | str:
    if value == "[not set]":
        raise Unknown("not_set")
    if value == "infinity":
        return value
    number = _int(value)
    return "infinity" if number == _U64_MAX else number


def _boolean(value: str) -> bool:
    if value not in {"yes", "no"}:
        raise Unknown("malformed")
    return value == "yes"


_PROPERTIES: dict[str, Callable[[str], object]] = {
    "LoadState": lambda value: _safe(value, _ENUM),
    "UnitFileState": lambda value: _safe(value, _ENUM, empty=True),
    "ActiveState": lambda value: _safe(value, _ENUM),
    "SubState": lambda value: _safe(value, _ENUM),
    "Type": lambda value: _safe(value, _ENUM),
    "Restart": lambda value: _safe(value, _ENUM),
    "RestartUSec": parse_usec,
    "TimeoutStartUSec": parse_usec,
    "TimeoutStopUSec": parse_usec,
    "WatchdogUSec": parse_usec,
    "KillMode": lambda value: _safe(value, _ENUM),
    "NRestarts": lambda value: _int(value, 0, 2**32),
    "MainPID": lambda value: _int(value, 0, 2**22),
    "ControlGroup": lambda value: _safe(value, _PATH, empty=True),
    "Slice": lambda value: _safe(value, _UNIT, empty=True),
    "User": lambda value: _safe(value, _NAME, empty=True),
    "Group": lambda value: _safe(value, _NAME, empty=True),
    "FragmentPath": lambda value: _safe(value, _PATH, empty=True),
    "MemoryMax": _quantity,
    "MemoryHigh": _quantity,
    "MemoryCurrent": _quantity,
    "TasksMax": _quantity,
    "TasksCurrent": _quantity,
    "CPUQuotaPerSecUSec": parse_usec,
    "Nice": lambda value: _int(value, -20, 19),
    "OOMPolicy": lambda value: _safe(value, _ENUM),
    "DevicePolicy": lambda value: _safe(value, _ENUM),
    "PrivateDevices": _boolean,
    "PrivateNetwork": _boolean,
    "NoNewPrivileges": _boolean,
    "ProtectSystem": lambda value: _safe(value, _ENUM),
}
_MANAGER: dict[str, Callable[[str], object]] = {
    "Version": lambda value: _safe(value, _VERSION),
    "SystemState": lambda value: _safe(value, _ENUM),
    "RuntimeWatchdogUSec": parse_usec,
}


def parse_show(text: str, parsers: dict[str, Callable[[str], object]]) -> dict[str, str]:
    """Raw ``Key=Value`` lines restricted to the requested keys, each at most once."""
    found: dict[str, str] = {}
    for line in text.splitlines():
        if not line:
            continue
        key, separator, value = line.partition("=")
        if not separator or key not in parsers or key in found or len(value) > 512:
            raise Unknown("malformed")
        found[key] = value
    return found


def bitmap(text: str, word_bits: int) -> set[int]:
    """Decode a sysfs capability bitmap (space-separated hex words, most significant first)."""
    words = text.split()
    if not words or len(words) > 64:
        raise Unknown("malformed")
    bits: set[int] = set()
    for index, word in enumerate(reversed(words)):
        if _HEX.fullmatch(word) is None or len(word) > word_bits // 4:
            raise Unknown("malformed")
        value = int(word, 16)
        bits.update(index * word_bits + bit for bit in range(word_bits) if value >> bit & 1)
    return bits


def _pair(text: str, separator: str) -> list[int]:
    parts = text.split(separator)
    if len(parts) != 2:
        raise Unknown("malformed")
    return [_int(part, 0, 2**31) for part in parts]


def _cpu_count(text: str) -> int:
    count = 0
    for chunk in text.split(","):
        low, _, high = chunk.partition("-")
        first = _int(low, 0, 4096)
        last = _int(high, first, 4096) if high else first
        count += last - first + 1
    return count


class Inventory:
    """Collect one sanitized observation. ``root`` and ``show`` are test seams only."""

    def __init__(
        self,
        root: str = "/",
        show: Show = systemctl_show,
        platform: Platform | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.root = os.path.realpath(root).rstrip("/")
        self.show = show
        self.platform = platform or Platform.current()
        self.clock = clock
        self.unknown: dict[str, str] = {}
        self.allowed = tuple(self.root + base for base in ("/proc/", "/sys/"))

    # -- primitive, audited reads -------------------------------------------------

    def _path(self, relative: str) -> str:
        if not relative.startswith("/") or "/../" in relative + "/" or "\0" in relative:
            raise Unknown("malformed")
        return self.root + relative

    def lstat(self, relative: str) -> os.stat_result:
        try:
            return os.lstat(self._path(relative))
        except (FileNotFoundError, NotADirectoryError) as error:
            raise Unknown("missing") from error
        except PermissionError as error:
            raise Unknown("permission_denied") from error
        except OSError as error:
            raise Unknown("unavailable") from error

    def read(self, relative: str, limit: int = _READ_LIMIT) -> str:
        """Read a regular ``/proc`` or ``/sys`` file. Anything else is refused unopened."""
        path = self._path(relative)
        before = self.lstat(relative)
        if not stat.S_ISREG(before.st_mode):
            raise Unknown("not_regular")
        if not os.path.realpath(path).startswith(self.allowed):
            raise Unknown("not_regular")
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOCTTY | os.O_CLOEXEC
        try:
            descriptor = os.open(path, flags)
        except (FileNotFoundError, NotADirectoryError) as error:
            raise Unknown("missing") from error
        except PermissionError as error:
            raise Unknown("permission_denied") from error
        except OSError as error:
            raise Unknown("unavailable") from error
        try:
            after = os.fstat(descriptor)
            if not stat.S_ISREG(after.st_mode) or (after.st_dev, after.st_ino) != (
                before.st_dev,
                before.st_ino,
            ):
                raise Unknown("not_regular")
            chunks: list[bytes] = []
            size = 0
            while size <= limit:
                chunk = os.read(descriptor, limit + 1 - size)
                if not chunk:
                    break
                chunks.append(chunk)
                size += len(chunk)
        except PermissionError as error:
            raise Unknown("permission_denied") from error
        except OSError as error:
            raise Unknown("unavailable") from error
        finally:
            os.close(descriptor)
        if size > limit:
            raise Unknown("too_large")
        try:
            return b"".join(chunks).decode("ascii")
        except UnicodeDecodeError as error:
            raise Unknown("malformed") from error

    def line(self, relative: str) -> str:
        text = self.read(relative).rstrip("\n")
        if not text:
            raise Unknown("empty")
        if "\n" in text:
            raise Unknown("malformed")
        return text

    def _number(self, relative: str) -> int:
        return _int(self.line(relative))

    def _token(self, relative: str) -> str:
        return _safe(self.line(relative), _ENUM)

    def listing(self, relative: str, pattern: str, cap: int) -> list[str]:
        if relative.startswith("/dev"):
            raise Unknown("malformed")
        try:
            names = os.listdir(self._path(relative))
        except (FileNotFoundError, NotADirectoryError) as error:
            raise Unknown("missing") from error
        except PermissionError as error:
            raise Unknown("permission_denied") from error
        except OSError as error:
            raise Unknown("unavailable") from error
        expression = re.compile(pattern + r"([0-9]{1,4})")
        matched = sorted(
            (int(found.group(1)), name)
            for name in names
            if (found := expression.fullmatch(name)) is not None
        )
        if len(matched) > cap:
            raise Unknown("too_many")
        return [name for _, name in matched]

    def attempt(self, key: str, action: Callable[[], T]) -> T | None:
        try:
            return action()
        except Unknown as error:
            self.unknown[key] = error.reason
        except (ValueError, IndexError, KeyError):
            self.unknown[key] = "malformed"
        return None

    # -- systemd ------------------------------------------------------------------

    def _show(
        self,
        unit: str | None,
        parsers: dict[str, Callable[[str], object]],
        key: str,
        deadline: float,
    ) -> dict[str, object]:
        remaining = deadline - self.clock()
        if remaining <= 0:
            self.unknown[key] = "timeout"
            return {}
        raw = self.attempt(
            key,
            lambda: parse_show(
                self.show(unit, tuple(parsers), min(_SHOW_TIMEOUT, remaining)), parsers
            ),
        )
        if raw is None:
            return {}
        if unit is not None and raw.get("LoadState") == "not-found":
            return {"LoadState": "not-found"}
        values: dict[str, object] = {}
        for name, parser in parsers.items():
            if name not in raw:
                self.unknown[f"{key}.{name}"] = "missing"
                values[name] = None
                continue
            values[name] = self.attempt(f"{key}.{name}", functools.partial(parser, raw[name]))
        return values

    # -- /proc --------------------------------------------------------------------

    def process(self, key: str, pid: str, unit_cgroup: object) -> dict[str, object]:
        base = f"/proc/{pid}"
        status = self.attempt(f"{key}.status", lambda: self.read(base + "/status"))
        fields: dict[str, list[str]] = {}
        for entry in (status or "").splitlines():
            name, _, rest = entry.partition(":")
            fields[name] = rest.split()

        def numbers(name: str, count: int) -> list[int]:
            if name not in fields:
                raise Unknown("missing")
            return [_int(value, 0, 2**32) for value in fields[name][:count]]

        def single(name: str) -> int:
            return numbers(name, 1)[0]

        result: dict[str, object] = {}
        if status is not None:
            result["uid"] = self.attempt(f"{key}.uid", lambda: numbers("Uid", 2))
            result["gid"] = self.attempt(f"{key}.gid", lambda: numbers("Gid", 2))
            for name, label in (
                ("NoNewPrivs", "no_new_privs"),
                ("Seccomp", "seccomp"),
                ("Threads", "threads"),
                ("VmRSS", "vm_rss_kib"),
            ):
                result[label] = self.attempt(f"{key}.{label}", functools.partial(single, name))
        result["comm"] = self.attempt(
            f"{key}.comm", lambda: _safe(self.line(base + "/comm"), _COMM)
        )

        def starttime() -> int:
            text = self.line(base + "/stat")
            return _int(text[text.rindex(")") + 2 :].split(" ")[19])

        result["starttime_ticks"] = self.attempt(f"{key}.starttime_ticks", starttime)

        def cgroup() -> str:
            lines = self.read(base + "/cgroup").splitlines()
            for prefix in ("0::", "1:name=systemd:"):
                for entry in lines:
                    if entry.startswith(prefix):
                        return _safe(entry[len(prefix) :], _PATH)
            raise Unknown("missing")

        path = self.attempt(f"{key}.cgroup", cgroup)
        result["cgroup"] = path
        result["cgroup_matches_unit"] = (
            None if path is None or unit_cgroup is None else path == unit_cgroup
        )
        if path is not None:
            owner = self.attempt(f"{key}.cgroup_owner", lambda: self.lstat("/sys/fs/cgroup" + path))
            result["cgroup_owner"] = None if owner is None else [owner.st_uid, owner.st_gid]
        return result

    # -- sysfs --------------------------------------------------------------------

    def framebuffer(self, name: str) -> dict[str, object]:
        base = f"/sys/class/graphics/{name}"
        key = f"display.{name}"

        def mode() -> list[int]:
            first = self.read(base + "/modes").splitlines()
            if not first:
                raise Unknown("empty")
            found = re.fullmatch(
                r"[A-Za-z]:([0-9]{1,5})x([0-9]{1,5})[pi]?(?:-[0-9]{1,4})?", first[0]
            )
            if found is None:
                raise Unknown("malformed")
            return [int(found.group(1)), int(found.group(2))]

        return {
            "mode": self.attempt(f"{key}.mode", mode),
            "virtual_size": self.attempt(
                f"{key}.virtual_size", lambda: _pair(self.line(base + "/virtual_size"), ",")
            ),
            "stride": self.attempt(f"{key}.stride", lambda: _int(self.line(base + "/stride"))),
            "bits_per_pixel": self.attempt(
                f"{key}.bits_per_pixel", lambda: _int(self.line(base + "/bits_per_pixel"), 1, 64)
            ),
            "rotate": self.attempt(
                f"{key}.rotate", lambda: _int(self.line(base + "/rotate"), 0, 3)
            ),
            "pan": self.attempt(f"{key}.pan", lambda: _pair(self.line(base + "/pan"), ",")),
        }

    def input_device(self, name: str) -> dict[str, object]:
        base = f"/sys/class/input/{name}/device"
        key = f"input.{name}"
        words = self.platform.long_bits

        def caps(attribute: str) -> set[int]:
            return bitmap(self.line(f"{base}/{attribute}"), words)

        events = self.attempt(f"{key}.ev", lambda: caps("capabilities/ev"))
        axes = self.attempt(f"{key}.abs", lambda: caps("capabilities/abs"))
        keys = self.attempt(f"{key}.key", lambda: caps("capabilities/key"))
        properties = self.attempt(f"{key}.properties", lambda: caps("properties"))
        multitouch = (
            None
            if events is None or axes is None
            else _EV_ABS in events and {_ABS_MT_POSITION_X, _ABS_MT_POSITION_Y} <= axes
        )
        direct = None if properties is None else _INPUT_PROP_DIRECT in properties
        return {
            "direct": direct,
            "multitouch": multitouch,
            "slots": None if axes is None else _ABS_MT_SLOT in axes,
            "tracking_id": None if axes is None else _ABS_MT_TRACKING_ID in axes,
            "btn_touch": None
            if keys is None or events is None
            else _EV_KEY in events and _BTN_TOUCH in keys,
            "abs_axes": None if axes is None else len(axes),
            "key_codes": None if keys is None else len(keys),
        }

    # -- the whole observation -------------------------------------------------------

    def collect(self) -> dict[str, object]:
        deadline = self.clock() + _SHOW_BUDGET
        manager = self._show(None, _MANAGER, "manager", deadline)
        units: dict[str, dict[str, object]] = {}
        for unit, role in UNITS.items():
            units[unit] = {
                "role": role,
                "properties": self._show(unit, _PROPERTIES, f"units.{unit}", deadline),
            }

        processes: dict[str, object] = {
            "self": self.process("processes.self", "self", None),
        }
        for unit, entry in units.items():
            properties = entry["properties"]
            assert isinstance(properties, dict)
            pid = properties.get("MainPID")
            if type(pid) is int and pid > 0:
                processes[unit] = self.process(
                    f"processes.{unit}", str(pid), properties.get("ControlGroup")
                )

        framebuffers = self.attempt(
            "display.nodes", lambda: self.listing("/sys/class/graphics", "fb", _MAX_FRAMEBUFFERS)
        )
        display = {name: self.framebuffer(name) for name in framebuffers or []}
        inputs = self.attempt(
            "input.nodes", lambda: self.listing("/sys/class/input", "event", _MAX_INPUTS)
        )
        devices = {name: self.input_device(name) for name in inputs or []}
        direct_multitouch = (
            None
            if inputs is None
            or any(
                item["direct"] is None or item["multitouch"] is None for item in devices.values()
            )
            else sum(1 for item in devices.values() if item["direct"] and item["multitouch"])
        )

        recovery = {
            name: self.metadata(f"recovery.{name}", path) for name, path in RECOVERY.items()
        }
        mounts = self.mounts()
        cgroup = self.cgroup()
        watchdog = self.watchdog()
        report: dict[str, object] = {
            "schema": SCHEMA,
            "eligible": False,
            "evidence": "local_read_only_observation",
            "not_measured": list(NOT_MEASURED),
            "host": {
                "architecture": self.attempt(
                    "host.architecture", lambda: _safe(self.platform.machine, _UNIT)
                ),
                "byteorder": self.platform.byteorder,
                "pointer_bits": self.platform.pointer_bits,
                "long_bits": self.platform.long_bits,
                "python": self.attempt("host.python", lambda: _safe(self.platform.python, _ENUM)),
            },
            "manager": manager,
            "units": units,
            "processes": processes,
            "display": {
                "count": None if framebuffers is None else len(framebuffers),
                "nodes": display,
            },
            "input": {
                "count": None if inputs is None else len(inputs),
                "direct_multitouch": direct_multitouch,
                "bitmap_word_bits": self.platform.long_bits,
                "nodes": devices,
            },
            "recovery": recovery,
            "mounts": mounts,
            "cgroup": cgroup,
            "limits": self.limits(),
            "watchdog": watchdog,
            "kernel": {
                "release": self.attempt(
                    "kernel.release",
                    lambda: _safe(self.line("/proc/sys/kernel/osrelease"), _VERSION),
                )
            },
        }
        report["abi"] = self.abi(units, display)
        report["prerequisites"] = self.prerequisites(
            units, processes, display, direct_multitouch, recovery, mounts, cgroup, watchdog
        )
        report["unknown"] = dict(sorted(self.unknown.items()))
        return report

    def metadata(self, key: str, path: str) -> dict[str, object] | None:
        info = self.attempt(key, lambda: self.lstat(path))
        if info is None:
            return None
        kinds = (
            (stat.S_ISDIR, "directory"),
            (stat.S_ISREG, "file"),
            (stat.S_ISLNK, "symlink"),
        )
        kind = next((label for test, label in kinds if test(info.st_mode)), "other")
        return {
            "type": kind,
            "mode": f"{stat.S_IMODE(info.st_mode):04o}",
            "uid": info.st_uid,
            "gid": info.st_gid,
        }

    def mounts(self) -> dict[str, object]:
        text = self.attempt("mounts", lambda: self.read("/proc/self/mountinfo", _MOUNTINFO_LIMIT))
        result: dict[str, object] = {}
        entries: list[tuple[str, str, bool]] = []
        for entry in (text or "").splitlines():
            head, separator, tail = entry.partition(" - ")
            fields, rest = head.split(" "), tail.split(" ")
            if not separator or len(fields) < 6 or len(rest) < 1:
                self.unknown["mounts"] = "malformed"
                return {target: None for target in MOUNTS}
            entries.append((fields[4], rest[0], "ro" in fields[5].split(",")))
        for target in MOUNTS:
            best: tuple[str, str, bool] | None = None
            for point, fstype, read_only in entries:
                inside = target == point or point == "/" or target.startswith(point + "/")
                if inside and (best is None or len(point) >= len(best[0])):
                    best = (point, fstype, read_only)
            if best is None:
                if text is not None:
                    self.unknown[f"mounts.{target}"] = "missing"
                result[target] = None
                continue
            observed = self.attempt(f"mounts.{target}", functools.partial(_safe, best[1], _ENUM))
            result[target] = {"mount_point": best[0], "fstype": observed, "read_only": best[2]}
        return result

    def cgroup(self) -> dict[str, object]:
        controllers = self.attempt(
            "cgroup.controllers",
            lambda: sorted(
                _safe(name, _ENUM)
                for name in self.line("/sys/fs/cgroup/cgroup.controllers").split()
            ),
        )
        return {"unified": controllers is not None, "controllers": controllers}

    def limits(self) -> dict[str, object]:
        meminfo = self.attempt("limits.meminfo", lambda: self.read("/proc/meminfo"))
        memory: dict[str, str] = {}
        for entry in (meminfo or "").splitlines():
            name, _, rest = entry.partition(":")
            memory[name] = rest.strip().removesuffix(" kB")

        def kib(name: str) -> int:
            if name not in memory:
                raise Unknown("missing")
            return _int(memory[name])

        def free(path: str) -> int:
            try:
                info = os.statvfs(self._path(path))
            except (FileNotFoundError, NotADirectoryError) as error:
                raise Unknown("missing") from error
            except PermissionError as error:
                raise Unknown("permission_denied") from error
            except OSError as error:
                raise Unknown("unavailable") from error
            return info.f_bavail * info.f_frsize

        def rlimit(label: str) -> list[int | str]:
            for entry in self.read("/proc/self/limits").splitlines():
                if entry.startswith(label + " "):
                    soft, hard = entry[len(label) :].split()[:2]
                    return [
                        value if value == "unlimited" else _int(value) for value in (soft, hard)
                    ]
            raise Unknown("missing")

        return {
            "mem_total_kib": None
            if meminfo is None
            else self.attempt("limits.mem_total_kib", lambda: kib("MemTotal")),
            "mem_available_kib": None
            if meminfo is None
            else self.attempt("limits.mem_available_kib", lambda: kib("MemAvailable")),
            "cpus_online": self.attempt(
                "limits.cpus_online",
                lambda: _cpu_count(self.line("/sys/devices/system/cpu/online")),
            ),
            "pid_max": self.attempt(
                "limits.pid_max", lambda: _int(self.line("/proc/sys/kernel/pid_max"))
            ),
            "var_free_bytes": self.attempt("limits.var_free_bytes", lambda: free("/var")),
            "run_free_bytes": self.attempt("limits.run_free_bytes", lambda: free("/run")),
            "open_files": self.attempt("limits.open_files", lambda: rlimit("Max open files")),
            "processes": self.attempt("limits.processes", lambda: rlimit("Max processes")),
        }

    def watchdog(self) -> dict[str, object]:
        names = self.attempt(
            "watchdog.nodes",
            lambda: self.listing("/sys/class/watchdog", "watchdog", _MAX_WATCHDOGS),
        )
        nodes: dict[str, object] = {}
        for name in names or []:
            base = f"/sys/class/watchdog/{name}"
            nodes[name] = {
                "timeout": self.attempt(
                    f"watchdog.{name}.timeout", functools.partial(self._number, base + "/timeout")
                ),
                "state": self.attempt(
                    f"watchdog.{name}.state", functools.partial(self._token, base + "/state")
                ),
            }
        return {"count": None if names is None else len(names), "nodes": nodes}

    # -- derived records -------------------------------------------------------------

    def abi(
        self, units: dict[str, dict[str, object]], display: dict[str, dict[str, object]]
    ) -> dict[str, object]:
        """Launcher-shaped comparison record. ``None`` means unobserved, never a default."""
        record: dict[str, object] = dict.fromkeys(ABI_KEYS)
        host = self.platform
        record.update(
            schema=1,
            architecture=self.attempt("abi.architecture", lambda: _safe(host.machine, _UNIT)),
            byteorder=host.byteorder,
            pointer_bits=host.pointer_bits,
            python=self.attempt("abi.python", lambda: _safe(host.python, _ENUM)),
            # struct input_event is two kernel longs then 2+2+4 bytes. Derived, not read.
            input_event_bytes=2 * host.long_bits // 8 + 8,
        )
        if len(display) == 1:
            node = next(iter(display.values()))
            mode, virtual, pan = node["mode"], node["virtual_size"], node["pan"]
            if isinstance(mode, list):
                record.update(width=mode[0], height=mode[1])
            if isinstance(virtual, list):
                record.update(virtual_width=virtual[0], virtual_height=virtual[1])
            if isinstance(pan, list):
                record.update(xoffset=pan[0], yoffset=pan[1])
            record.update(stride=node["stride"], rotation=node["rotate"])
        stock = units[STOCK_UNIT]["properties"]
        assert isinstance(stock, dict)
        if stock.get("LoadState") == "loaded":
            record["stock_unit"] = STOCK_UNIT
            for key in ABI_KEYS[ABI_KEYS.index("UnitFileState") :]:
                record[key] = stock.get(key)
        return record

    def prerequisites(
        self,
        units: dict[str, dict[str, object]],
        processes: dict[str, object],
        display: dict[str, dict[str, object]],
        direct_multitouch: int | None,
        recovery: dict[str, dict[str, object] | None],
        mounts: dict[str, object],
        cgroup: dict[str, object],
        watchdog: dict[str, object],
    ) -> dict[str, bool | None]:
        def state(unit: str, name: str) -> object:
            properties = units[unit]["properties"]
            assert isinstance(properties, dict)
            return properties.get(name)

        def known(value: object, check: Callable[[object], bool]) -> bool | None:
            return None if value is None else check(value)

        stock_process = processes.get(STOCK_UNIT)
        kiosk = [state(unit, "LoadState") for unit in KIOSK_UNITS]
        rescue = recovery["rescue_only"]
        var = mounts.get("/var")
        displays = "display.nodes" not in self.unknown
        return {
            "single_framebuffer": len(display) == 1 if displays else None,
            "single_direct_multitouch": known(direct_multitouch, lambda count: count == 1),
            "stock_unit_loaded": known(state(STOCK_UNIT, "LoadState"), lambda s: s == "loaded"),
            "stock_main_process_in_unit_cgroup": (
                stock_process.get("cgroup_matches_unit") is True
                if isinstance(stock_process, dict)
                and stock_process.get("cgroup_matches_unit") is not None
                else None
            ),
            "message_bus_active": known(state(BUS_UNIT, "ActiveState"), lambda s: s == "active"),
            "kiosk_units_absent": None
            if None in kiosk
            else all(load == "not-found" for load in kiosk),
            "rescue_only_private": (
                False
                if self.unknown.get("recovery.rescue_only") == "missing"
                else known(
                    rescue,
                    lambda info: (
                        isinstance(info, dict)
                        and info["type"] == "directory"
                        and info["mode"] == "0700"
                    ),
                )
            ),
            "var_persistent_writable": known(
                var,
                lambda info: (
                    isinstance(info, dict)
                    and info["fstype"] not in {None, "tmpfs", "ramfs"}
                    and info["read_only"] is False
                ),
            ),
            "cgroup_v2": cgroup["unified"] is True
            or (None if self.unknown.get("cgroup.controllers") != "missing" else False),
            "hardware_watchdog_present": known(watchdog["count"], lambda count: count != 0),
        }


def main(argv: list[str]) -> int:
    isolated = sys.flags.isolated == 1 and sys.flags.no_site == 1
    if argv != ["--local-inventory"] or not isolated or not sys.flags.dont_write_bytecode:
        print(
            "usage: /usr/bin/python3.10 -ISB - --local-inventory < kiosk_inventory.py",
            file=sys.stderr,
        )
        return 2
    report = Inventory().collect()
    sys.stdout.write(json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
