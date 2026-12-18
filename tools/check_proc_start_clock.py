"""Read-only #143 check: do /proc start ticks stay on the CLOCK_MONOTONIC timeline?

The bus watchdog's crash-loop origin gate (``_writer_start_bound`` in
``src/brilliant_bus_watchdog/health.py``) assumes that a process's ``/proc``
start tick divided by ``SC_CLK_TCK`` never runs behind CLOCK_MONOTONIC at the
moment the process started, and that without suspend it does not run ahead
either. This tool measures both on the machine that runs it. Run it on a panel
with the source on stdin and nothing installed::

    ssh root@<panel> '/data/switch-embedded/env/bin/python3 -ISB -' \\
        < tools/check_proc_start_clock.py

Standalone and stdlib-only (Python 3.10). It forks ``--samples`` short-lived
children of itself (each blocks on a pipe, exits without running anything and
is reaped) and reads ``/proc/<pid>/stat`` of every process. It writes nothing,
opens no network socket and never reads ``cmdline``, ``environ`` or files
outside ``/proc``. The JSON report carries only counts, clock margins and a
verdict: no PIDs, process names, hostnames or boot identifiers.

Exit status: 0 ``pass``, 1 ``fail``, 2 ``inconclusive`` or invalid arguments.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

SCHEMA = "brilliant-proc-start-clock/1"
PROC = Path("/proc")
MAX_SAMPLES = 200
SCAN_LIMIT = 8192
# Fields after the parenthesised comm start at field 3 (state); starttime is 22.
_START_INDEX = 22 - 3


class Probe(NamedTuple):
    """One forked child: CLOCK_MONOTONIC just before and after fork, its tick."""

    before_s: float
    after_s: float
    ticks: int


def parse_start_ticks(text: str) -> int:
    """Return field 22 (starttime, clock ticks since boot) of a /proc stat line."""
    close = text.rfind(")")
    if close < 0 or "(" not in text[:close]:
        raise ValueError("malformed stat line")
    fields = text[close + 1 :].split()
    if len(fields) <= _START_INDEX or not fields[_START_INDEX].isdigit():
        raise ValueError("malformed stat line")
    return int(fields[_START_INDEX])


def _read_start(path: Path) -> int:
    with open(path, "rb") as handle:
        data = handle.read(4096)
    return parse_start_ticks(data.decode("ascii", "replace"))


def scan(root: Path, limit: int = SCAN_LIMIT) -> tuple[list[int], int, int]:
    """Start ticks of up to *limit* processes, how many were unreadable, how many skipped."""
    starts: list[int] = []
    unreadable = 0
    try:
        names = [entry.name for entry in os.scandir(root) if entry.name.isdigit()]
    except OSError:
        return starts, unreadable, 0
    for name in names[:limit]:
        try:
            starts.append(_read_start(root / name / "stat"))
        except (OSError, ValueError):
            unreadable += 1  # exited mid-scan or unreadable
    return starts, unreadable, max(0, len(names) - limit)


def probe(samples: int) -> tuple[list[Probe], int]:
    """Fork *samples* idle children and bracket each one's start on CLOCK_MONOTONIC."""
    probes: list[Probe] = []
    errors = 0
    for _ in range(samples):
        try:
            read_end, write_end = os.pipe()
        except OSError:
            errors += 1
            continue
        try:
            before = time.clock_gettime(time.CLOCK_MONOTONIC)
            pid = os.fork()
            if pid == 0:  # child: wait for the parent's read, then leave at once
                try:
                    os.close(write_end)
                    os.read(read_end, 1)
                finally:
                    os._exit(0)
            after = time.clock_gettime(time.CLOCK_MONOTONIC)
        except OSError:
            os.close(read_end)
            os.close(write_end)
            errors += 1
            continue
        os.close(read_end)
        try:
            probes.append(Probe(before, after, _read_start(PROC / str(pid) / "stat")))
        except (OSError, ValueError):
            errors += 1
        finally:
            os.close(write_end)
            os.waitpid(pid, 0)
    return probes, errors


def _tick_rate() -> int | None:
    try:
        rate = os.sysconf("SC_CLK_TCK")
    except (OSError, ValueError):
        return None
    return rate if rate > 0 else None


def _clocks() -> tuple[float, float | None]:
    """CLOCK_MONOTONIC now, and CLOCK_BOOTTIME minus CLOCK_MONOTONIC (None if absent)."""
    now = time.clock_gettime(time.CLOCK_MONOTONIC)
    boottime = getattr(time, "CLOCK_BOOTTIME", None)
    if boottime is None:
        return now, None
    try:
        first = time.clock_gettime(boottime)
        middle = time.clock_gettime(time.CLOCK_MONOTONIC)
        last = time.clock_gettime(boottime)
    except OSError:
        return now, None
    return now, (first + last) / 2 - middle


def _round(value: float | None) -> float | None:
    return None if value is None else round(value, 6) + 0.0  # no "-0.0"


def evaluate(
    *,
    hz: int | None,
    probes: Sequence[Probe],
    probe_errors: int,
    scan_starts: Sequence[int],
    scan_unreadable: int,
    scan_skipped: int = 0,
    now_s: float,
    boot_offset_s: float | None,
) -> dict[str, object]:
    """Build the redacted report from already collected samples."""
    reasons: list[str] = []
    ahead = behind = future = 0
    worst_ahead: float | None = None
    worst_bound: float | None = None
    worst_scan: float | None = None
    fork_window = max((sample.after_s - sample.before_s for sample in probes), default=None)
    if hz is not None:
        for sample in probes:
            over = sample.ticks / hz - sample.after_s
            margin = (sample.ticks + 1) / hz - sample.before_s
            ahead += over > 0
            behind += margin < 0
            worst_ahead = over if worst_ahead is None else max(worst_ahead, over)
            worst_bound = margin if worst_bound is None else min(worst_bound, margin)
        for ticks in scan_starts:
            over = ticks / hz - now_s
            future += over > 0
            worst_scan = over if worst_scan is None else max(worst_scan, over)
        if ahead:
            reasons.append("start_tick_after_monotonic")
        if behind:
            reasons.append("start_bound_before_monotonic")
        if future:
            reasons.append("process_start_after_now")
    if hz is None:
        verdict = "inconclusive"
        reasons.append("clock_tick_rate_unavailable")
    elif reasons:
        verdict = "fail"
    elif not probes:
        verdict = "inconclusive"
        reasons.append("no_probe_samples")
    elif probe_errors or scan_skipped:
        # A partial run cannot vouch for the samples it never took.
        verdict = "inconclusive"
        if probe_errors:
            reasons.append("probe_errors")
        if scan_skipped:
            reasons.append("scan_truncated")
    else:
        verdict = "pass"
    return {
        "schema": SCHEMA,
        "clk_tck": hz,
        "boottime_minus_monotonic_s": _round(boot_offset_s),
        "probe": {
            "samples": len(probes),
            "errors": probe_errors,
            "start_after_monotonic": ahead,
            "max_start_minus_after_s": _round(worst_ahead),
            "bound_before_start": behind,
            "min_bound_minus_before_s": _round(worst_bound),
            "max_fork_window_s": _round(fork_window),
        },
        "scan": {
            "processes": len(scan_starts),
            "unreadable": scan_unreadable,
            "skipped": scan_skipped,
            "start_after_now": future,
            "max_start_minus_now_s": _round(worst_scan),
        },
        "verdict": verdict,
        "reasons": reasons,
    }


def _samples(value: str) -> int:
    try:
        count = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected an integer") from None
    if not 1 <= count <= MAX_SAMPLES:
        raise argparse.ArgumentTypeError(f"expected 1..{MAX_SAMPLES}")
    return count


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only #143 check of /proc start ticks against CLOCK_MONOTONIC."
    )
    parser.add_argument("--samples", type=_samples, default=20, help="forked probes (1-200)")
    arguments = parser.parse_args(argv)
    hz = _tick_rate()
    probes, errors = probe(arguments.samples)
    starts, unreadable, skipped = scan(PROC)
    now, offset = _clocks()
    report = evaluate(
        hz=hz,
        probes=probes,
        probe_errors=errors,
        scan_starts=starts,
        scan_unreadable=unreadable,
        scan_skipped=skipped,
        now_s=now,
        boot_offset_s=offset,
    )
    print(json.dumps(report, indent=2))
    return {"pass": 0, "fail": 1}.get(str(report["verdict"]), 2)


if __name__ == "__main__":
    sys.exit(main())
