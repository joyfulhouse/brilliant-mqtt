"""Offline #153 timing replay. See docs/brilliant-panel/diyhue-bridge.md."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from statistics import median
from typing import BinaryIO

STAGES = ("arrival", "cache", "api", "read", "display", "settled")
MAX_ROWS = 50_000
ROW = re.compile(rb"([0-9]{1,12}),([1-9][0-9]{0,8}),([a-z]+),([0-9]{1,9})\r?\n?")


@dataclass
class Distribution:
    count: int
    median: float | None
    p95: int | None
    maximum: int | None


def distribution(values: list[int]) -> Distribution:
    if not values:
        return Distribution(0, None, None, None)
    values.sort()
    n = len(values)
    return Distribution(n, median(values), values[(95 * n - 1) // 100], values[-1])


@dataclass
class Stage:
    samples: int
    matches: int
    superseded: int
    timeouts: int
    unresolved: int
    delay_ms: Distribution


@dataclass
class Report:
    events: int
    lights: int
    end_ms: int
    timeout_ms: int
    stages: dict[str, Stage]
    read_intervals_ms: Distribution
    display_regressions: int | None


@dataclass
class Change:
    number: int
    start: int
    first: dict[str, int] = field(default_factory=dict)
    displaying: bool = False


def analyze(stream: BinaryIO, stages: Sequence[str], *, end_ms: int, timeout_ms: int) -> Report:
    """Measure first matches per stage while each HA change is current."""
    if not 0 <= end_ms < 10**12 or not 0 < timeout_ms < 10**12:
        raise ValueError("invalid observation window or timeout")
    if not stages or not set(stages) <= set(STAGES) or len(set(stages)) != len(stages):
        raise ValueError("invalid or repeated stage")
    if "settled" in stages and "display" not in stages:
        raise ValueError("settled requires display observations")

    recorded: set[tuple[int, int]] = set()
    current: dict[int, Change] = {}
    last_read: dict[int, int] = {}
    intervals: list[int] = []
    delays: dict[str, list[int]] = {stage: [] for stage in stages}
    superseded = dict.fromkeys(stages, 0)
    timeouts = dict.fromkeys(stages, 0)
    unresolved = dict.fromkeys(stages, 0)

    def finish(change: Change, now: int, *, replaced: bool) -> None:
        for stage in stages:
            if stage in change.first:
                delays[stage].append(change.first[stage] - change.start)
            elif now - change.start >= timeout_ms:
                timeouts[stage] += 1
            elif replaced:
                superseded[stage] += 1
            else:
                unresolved[stage] += 1

    previous = regressions = 0
    for line, raw in enumerate(iter(lambda: stream.readline(65), b""), 1):
        match = ROW.fullmatch(raw)
        if line > MAX_ROWS or not match:
            raise ValueError(f"invalid or oversized trace at row {line}")
        now, light, stage, number = (
            int(match[1]),
            int(match[2]),
            match[3].decode("ascii"),
            int(match[4]),
        )
        if not previous <= now <= end_ms:
            raise ValueError(f"timestamp out of order or outside window at row {line}")
        previous = now
        active = current.get(light)
        if stage == "ha":
            if not number or (active and number <= active.number):
                raise ValueError(f"expected increasing HA change number at row {line}")
            if active:
                finish(active, now, replaced=True)
            current[light] = Change(number, now)
            recorded.add((light, number))
            continue
        if stage not in delays:
            raise ValueError(f"undeclared stage at row {line}")
        if number and (light, number) not in recorded:
            raise ValueError(f"unknown change for this light at row {line}")
        if stage == "read":
            if light in last_read:
                intervals.append(now - last_read[light])
            last_read[light] = now
        if not active or now - active.start > timeout_ms:
            continue
        matches = number == active.number
        if stage == "settled" and matches and not active.displaying:
            raise ValueError(f"settled without a matching display at row {line}")
        if stage == "display":
            if active.displaying and not matches:
                regressions += 1
                active.first.pop("settled", None)
            active.displaying = matches
        if matches:
            active.first.setdefault(stage, now)

    for change in current.values():
        finish(change, end_ms, replaced=False)
    events = len(recorded)
    results = {
        stage: Stage(
            samples=events - superseded[stage],
            matches=len(values),
            superseded=superseded[stage],
            timeouts=timeouts[stage],
            unresolved=unresolved[stage],
            delay_ms=distribution(values),
        )
        for stage, values in delays.items()
    }
    return Report(
        events,
        len(current),
        end_ms,
        timeout_ms,
        results,
        distribution(intervals),
        regressions if "display" in stages else None,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end-ms", type=int, required=True)
    parser.add_argument("--timeout-ms", type=int, required=True)
    parser.add_argument("--stages", nargs="+", choices=STAGES, required=True)
    args = parser.parse_args()
    try:
        report = analyze(
            sys.stdin.buffer, args.stages, end_ms=args.end_ms, timeout_ms=args.timeout_ms
        )
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(asdict(report), indent=2))


if __name__ == "__main__":
    main()
