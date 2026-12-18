"""Read-only #173 checks: group-addressed RX on a panel, neighbour states on a host.

``rx`` runs on a panel. It reads each interface's received-packet and
received-multicast counters twice, a bounded window apart, and reports the
deltas. Run it with the source on stdin and nothing installed::

    ssh root@<panel> '/data/switch-embedded/env/bin/python3 -ISB - rx --iface wlan0' \\
        < tools/check_group_rx.py

``neigh`` runs on the broker or Home Assistant host. It summarises
``ip -j neigh show`` output read from stdin or ``--file``::

    ip -j neigh show | python3 tools/check_group_rx.py neigh --target <panel-ip>

Standalone and stdlib-only (Python 3.10). ``rx`` reads only ``operstate`` and
``statistics/{rx_packets,multicast}`` under ``/sys/class/net`` (falling back
to ``/proc/net/dev``) and never a device ``address``. ``neigh`` reads only its
input. Neither writes, sends a packet or runs a command. Reports contain counts,
neighbour states, short interface names or aliases and a verdict: never
addresses, MACs or hostnames. Targets are reported as ``target1..n`` in the
order given.

The multicast counter is maintained by the network driver. Whether it is
maintained at all, and whether it includes broadcast frames, is driver-specific.
Validate it on a healthy control of the same model before trusting a ``none``.

Exit status: 0 ``pass`` (or a ``neigh`` summary without targets, verdict
``null``), 1 ``fail``, 2 ``inconclusive`` or invalid input.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

RX_SCHEMA = "brilliant-group-rx/1"
NEIGH_SCHEMA = "brilliant-neigh-states/1"
SYS_NET = Path("/sys/class/net")
PROC_NET_DEV = Path("/proc/net/dev")
MAX_WINDOW_S = 600
MAX_INTERFACES = 64
MAX_INPUT_BYTES = 8 * 1024 * 1024
MAX_ENTRIES = 65536
USABLE = frozenset({"REACHABLE", "STALE", "DELAY", "PROBE", "PERMANENT", "NOARP"})
UNRESOLVED = frozenset({"INCOMPLETE", "FAILED"})
_PLAIN_NAME = re.compile(r"[a-z]{1,12}[0-9]{0,3}")


class Counters(NamedTuple):
    rx_packets: int
    group_rx: int
    source: str


def _read_int(path: Path) -> int:
    text = path.read_text(encoding="ascii").strip()
    if not text.isdigit():
        raise ValueError("counter is not a nonnegative integer")
    return int(text)


def parse_proc_net_dev(text: str) -> dict[str, tuple[int, int]]:
    """Map interface name to (received packets, received multicast)."""
    counters: dict[str, tuple[int, int]] = {}
    for line in text.splitlines()[2:]:
        name, separator, rest = line.partition(":")
        fields = rest.split()
        if not separator or len(fields) < 8 or not all(f.isdigit() for f in fields[:8]):
            continue
        counters[name.strip()] = (int(fields[1]), int(fields[7]))
    return counters


def interfaces(sys_root: Path = SYS_NET) -> list[str]:
    """Interfaces whose operstate is ``up``, loopback excluded, sorted."""
    names: list[str] = []
    try:
        entries = sorted(path.name for path in sys_root.iterdir())
    except OSError:
        return names
    for name in entries:
        if name == "lo":
            continue
        try:
            state = (sys_root / name / "operstate").read_text(encoding="ascii").strip()
        except (OSError, UnicodeDecodeError):
            continue
        if state == "up":
            names.append(name)
    return names[:MAX_INTERFACES]


def read_counters(
    names: Iterable[str], sys_root: Path = SYS_NET, proc_dev: Path = PROC_NET_DEV
) -> dict[str, Counters | None]:
    """Current counters for each name, from sysfs or else /proc/net/dev."""
    proc: dict[str, tuple[int, int]] | None = None
    result: dict[str, Counters | None] = {}
    for name in names:
        statistics = sys_root / name / "statistics"
        try:
            result[name] = Counters(
                _read_int(statistics / "rx_packets"), _read_int(statistics / "multicast"), "sysfs"
            )
            continue
        except (OSError, ValueError, UnicodeDecodeError):
            pass
        if proc is None:
            try:
                proc = parse_proc_net_dev(proc_dev.read_text(encoding="ascii", errors="replace"))
            except OSError:
                proc = {}
        row = proc.get(name)
        result[name] = None if row is None else Counters(row[0], row[1], "proc")
    return result


def _label(name: str, index: int) -> str:
    return name if _PLAIN_NAME.fullmatch(name) else f"if{index}"


def compare_rx(
    before: Mapping[str, Counters | None],
    after: Mapping[str, Counters | None],
    *,
    window_s: float,
    min_frames: int,
) -> dict[str, object]:
    """Build the redacted RX report from two counter snapshots."""
    rows: list[dict[str, object]] = []
    results: list[str] = []
    for index, name in enumerate(before, start=1):
        first, last = before[name], after.get(name)
        row: dict[str, object] = {"interface": _label(name, index)}
        if first is None or last is None or first.source != last.source:
            result = "missing"
        else:
            packets = last.rx_packets - first.rx_packets
            group = last.group_rx - first.group_rx
            row.update(source=last.source, rx_packets_delta=packets, group_rx_delta=group)
            if packets < 0 or group < 0:
                result = "reset"
            elif group >= min_frames:
                result = "received"
            elif packets == 0:
                result = "idle"
            elif last.group_rx == 0:
                # Never counted a group frame since boot: the driver may not
                # maintain this counter at all, so silence proves nothing.
                result = "counter_zero_since_boot"
            elif group:
                result = "below_minimum"
            else:
                result = "none"
        row["result"] = result
        results.append(result)
        rows.append(row)
    if "none" in results or "below_minimum" in results:
        verdict = "fail"
    elif "received" in results and set(results) <= {"received", "idle"}:
        verdict = "pass"
    else:
        verdict = "inconclusive"
    return {
        "schema": RX_SCHEMA,
        "window_s": round(window_s, 3),
        "min_frames": min_frames,
        "interfaces": rows,
        "verdict": verdict,
    }


def measure(
    names: Sequence[str] | None,
    window_s: float,
    min_frames: int,
    *,
    sys_root: Path = SYS_NET,
    proc_dev: Path = PROC_NET_DEV,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Sample counters, wait *window_s*, sample again and compare."""
    selected = list(names) if names else interfaces(sys_root)
    start = clock()
    before = read_counters(selected, sys_root, proc_dev)
    sleep(window_s)
    after = read_counters(selected, sys_root, proc_dev)
    return compare_rx(before, after, window_s=clock() - start, min_frames=min_frames)


def _address(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return str(ipaddress.ip_address(value.split("%", 1)[0]))
    except ValueError:
        return value


def _states(entry: dict[str, object]) -> list[str]:
    state = entry.get("state")
    if isinstance(state, str):
        return [state]
    if isinstance(state, list):
        return [item for item in state if isinstance(item, str)]
    return []


def summarize_neigh(
    data: object, targets: Sequence[str] = (), dev: str | None = None
) -> dict[str, object]:
    """Build the redacted neighbour report from parsed ``ip -j neigh`` JSON."""
    if not isinstance(data, list) or len(data) > MAX_ENTRIES:
        raise ValueError("expected the JSON array printed by `ip -j neigh show`")
    if not all(isinstance(entry, dict) for entry in data):
        raise ValueError("expected neighbour objects")
    entries: list[dict[str, object]] = [
        entry for entry in data if dev is None or entry.get("dev") == dev
    ]
    tally: Counter[str] = Counter()
    unresolved_entries = 0
    by_address: dict[str, list[str]] = {}
    for entry in entries:
        states = _states(entry) or ["NONE"]
        tally.update(states)
        unresolved_entries += bool(UNRESOLVED.intersection(states))
        key = _address(entry.get("dst"))
        if key is not None:
            by_address.setdefault(key, []).extend(states)
    rows: list[dict[str, object]] = []
    results: list[str] = []
    for index, target in enumerate(targets, start=1):
        states = sorted(set(by_address.get(_address(target) or "", [])))
        if not states:
            result = "missing"
        elif USABLE.intersection(states):
            result = "usable"
        elif UNRESOLVED.intersection(states):
            result = "unresolved"
        else:
            result = "unknown"
        results.append(result)
        rows.append({"target": f"target{index}", "states": states, "result": result})
    if targets:
        if "unresolved" in results:
            verdict = "fail"
        elif all(result == "usable" for result in results):
            verdict = "pass"
        else:
            verdict = "inconclusive"
    else:
        verdict = None  # a summary only: stale entries for departed hosts are normal
    return {
        "schema": NEIGH_SCHEMA,
        "entries": len(entries),
        "states": dict(sorted(tally.items())),
        "unresolved_entries": unresolved_entries,
        "targets": rows,
        "verdict": verdict,
    }


def _bounded(low: int, high: int) -> Callable[[str], int]:
    def parse(value: str) -> int:
        try:
            number = int(value)
        except ValueError:
            raise argparse.ArgumentTypeError("expected an integer") from None
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"expected {low}..{high}")
        return number

    return parse


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only #173 group-addressed RX and neighbour-state checks."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    rx = commands.add_parser("rx", help="panel: group-addressed RX counter deltas")
    rx.add_argument("--window", type=_bounded(1, MAX_WINDOW_S), default=60, help="seconds")
    rx.add_argument("--iface", action="append", help="interface (repeatable; default: all up)")
    rx.add_argument("--min-frames", type=_bounded(1, 1_000_000), default=1)
    neigh = commands.add_parser("neigh", help="host: summarise `ip -j neigh show` output")
    neigh.add_argument("--file", type=Path, help="read this file instead of stdin")
    neigh.add_argument("--target", action="append", default=[], help="address (repeatable)")
    neigh.add_argument("--dev", help="only entries on this interface")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.command == "rx":
        if arguments.iface and len(arguments.iface) > MAX_INTERFACES:
            print("Invalid input: too many interfaces", file=sys.stderr)
            return 2
        report = measure(arguments.iface, arguments.window, arguments.min_frames)
    else:
        try:
            if arguments.file is None:
                raw = sys.stdin.read(MAX_INPUT_BYTES + 1)
            else:
                with open(arguments.file, encoding="utf-8") as handle:
                    raw = handle.read(MAX_INPUT_BYTES + 1)
            if len(raw) > MAX_INPUT_BYTES:
                raise ValueError("input too large")
            report = summarize_neigh(json.loads(raw), arguments.target, arguments.dev)
        except (OSError, ValueError, RecursionError) as error:
            # Never echo the input: JSON errors can quote it.
            reason = "unreadable or invalid neighbour JSON"
            if isinstance(error, ValueError) and not isinstance(error, json.JSONDecodeError):
                reason = str(error)
            print(f"Invalid input: {reason}", file=sys.stderr)
            return 2
    print(json.dumps(report, indent=2))
    verdict = report["verdict"]
    return 0 if verdict in ("pass", None) else 1 if verdict == "fail" else 2


if __name__ == "__main__":
    sys.exit(main())
