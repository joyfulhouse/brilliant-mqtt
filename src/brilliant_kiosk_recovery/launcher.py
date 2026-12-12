"""Sealed role entry points. Only non-actuating, synthetic ABI assessment is enabled."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from .helper import UNIT, KioskError, require
from .launcher_supervision import Guard, Rescue, SupervisedHelper

ROOT = Path("/var/lib/brilliant-plugin-recovery")
RUNTIME = Path("/run/brilliant-kiosk-recovery")
_ABI = {
    "schema": 1,
    "architecture": "armv7l",
    "byteorder": "little",
    "pointer_bits": 32,
    "python": "cpython-3.10",
    "input_event_bytes": 16,
    "width": 720,
    "height": 1280,
    "virtual_width": 720,
    "virtual_height": 3840,
    "stride": 2880,
    "pixel_format": "BGRA8888",
    "rotation": 0,
    "xoffset": 0,
    "yoffset": 0,
    "touch_x_max": 719,
    "touch_y_max": 1279,
    "stock_unit": UNIT,
    "UnitFileState": "enabled",
    "ActiveState": "active",
    "SubState": "running",
    "Type": "notify",
    "Restart": "always",
    "RestartUSec": 3000000,
    "TimeoutStartUSec": 60000000,
    "TimeoutStopUSec": 60000000,
    "WatchdogUSec": 60000000,
    "KillMode": "control-group",
    "NRestarts": 0,
}


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    require(len(fields) == len(pairs))
    return fields


def qualify(raw: bytes) -> dict[str, object]:
    """Compare data only. The report is never a firmware profile or a grant."""
    require(0 < len(raw) <= 2048)
    fields = json.loads(raw.decode("ascii"), object_pairs_hook=_unique)
    require(type(fields) is dict and fields.keys() == _ABI.keys())
    mismatch = [
        key
        for key, value in _ABI.items()
        if type(fields[key]) is not type(value) or fields[key] != value
    ]
    return {
        "eligible": False,
        "abi_match": not mismatch,
        "mismatch": mismatch,
        "missing": ["reviewed_profile", "independent_runtime", "rescue_proof", "stock_proof"],
    }


def _binding(role: str) -> Guard:
    """No firmware bindings. A future binding must be compiled into the reviewed image."""
    raise KioskError("kiosk_unqualified")


def dispatch(role: str, args: list[str], guard: Guard, root: Path, runtime: Path) -> None:
    """Internal test seam. No path, adapter or runtime selection from the command line."""
    if role == "rescue":
        require(args == ["watch"])
        Rescue(root, runtime, guard).watch()
        return
    require(role == "helper")
    from .service import KioskService

    worker = SupervisedHelper(root, runtime, guard.firmware)
    worker.check_admission()
    KioskService(root, worker).dispatch(args)


def main(role: str) -> int:
    try:
        require(sys.flags.isolated == 1 and sys.flags.no_site == 1)
        require(role in {"helper", "rescue"})
        args = sys.argv[1:]
        if args == ["qualify"]:
            print(json.dumps(qualify(sys.stdin.buffer.read(2049)), sort_keys=True))
        else:
            dispatch(role, args, _binding(role), ROOT, RUNTIME)
        return 0
    except (OSError, ValueError, RecursionError, KioskError):
        print("kiosk_unqualified_or_unavailable", file=sys.stderr)
        return 1
