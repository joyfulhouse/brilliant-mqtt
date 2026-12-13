"""Compare one paired, sanitized #164 display trace offline. Never qualify a release."""

from __future__ import annotations

import json
import sys
from itertools import pairwise
from typing import Any, NamedTuple

HOLD_MS = 80_000
STABILITY_MS = 10_000


class Sample(NamedTuple):
    ms: int
    state: str | None
    brightness: int | None

    def matches(self, target: Sample) -> bool:
        return self.state == target.state and (
            target.brightness is None or self.brightness == target.brightness
        )


def _fields(record: object, *names: str) -> dict[str, Any]:
    if not isinstance(record, dict) or record.keys() != set(names):
        raise ValueError(f"expected exactly: {', '.join(names)}")
    return record


def _ms(value: object) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("expected nonnegative integer milliseconds")
    return value


def _samples(rows: object) -> list[Sample]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("expected a nonempty trace")
    samples: list[Sample] = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            raise ValueError("expected [ms, state, brightness]")
        timestamp, state, brightness = row
        if state not in (None, "ON", "OFF"):
            raise ValueError("invalid state")
        if brightness is not None and (type(brightness) is not int or not 0 <= brightness <= 255):
            raise ValueError("invalid brightness")
        sample = Sample(_ms(timestamp), state, brightness)
        if samples and sample.ms <= samples[-1].ms:
            raise ValueError("timestamps must strictly increase")
        samples.append(sample)
    return samples


def _target(kind: str, requests: list[Sample]) -> Sample:
    last = requests[-1]
    if kind == "step" and len(requests) == 1:
        if last.state == "ON" or (last.state == "OFF" and last.brightness is None):
            return last
    if kind == "burst" and len(requests) == 10:
        if all(row.state == "ON" and row.brightness is not None for row in requests):
            return last
    if kind == "partial" and len(requests) == 2:
        first = requests[0]
        if first.state is None and first.brightness is not None and last[1:] == ("ON", None):
            return Sample(last.ms, "ON", first.brightness)
    raise ValueError("expected one step, ten ON/brightness writes or brightness then ON")


def _display(
    samples: list[Sample], requests: list[Sample], target: Sample, limit: int, gap: int
) -> dict[str, object]:
    if samples[0].ms >= requests[0].ms or samples[0].state is None:
        raise ValueError("missing known starting state before first request")
    if any(right.ms - left.ms > gap for left, right in pairwise(samples)):
        raise ValueError("observation gap exceeds declared resolution")
    if samples[-1].ms <= target.ms:
        raise ValueError("no observation after final request")
    if any(row.ms == target.ms for row in samples):
        raise ValueError("ambiguous observation at the last request timestamp")
    before = [row for row in samples if row.ms < target.ms]
    if any(row.state is None for row in before):
        raise ValueError("unknown state before final request")
    if target.brightness is not None and any(
        row.state == target.state and row.brightness is None for row in before
    ):
        raise ValueError("unknown starting brightness cannot establish a change")
    if any(row.matches(target) for row in before):
        raise ValueError("target already displayed before last request")
    after = samples[len(before) :]
    match = next((row for row in after if row.matches(target)), None)
    elapsed = match.ms - target.ms if match else None
    end = samples[-1].ms
    within_limit = elapsed <= limit if elapsed is not None else None
    if match is None and end >= target.ms + limit:
        within_limit = False
    stable = None
    if match:
        until = match.ms + STABILITY_MS
        for row in after:
            if row.ms <= match.ms:
                continue
            if not row.matches(target):
                stable = False if row.ms <= until else None
                break
            if row.ms >= until:
                stable = True
                break
    return {
        "request_span_ms": target.ms - requests[0].ms,
        "first_match_ms": elapsed,
        "within_limit": within_limit,
        "stable_10s": stable,
        "observed_through_ms": end - target.ms,
    }


def _alias(value: object) -> int:
    if type(value) is not int or not 1 <= value <= 65535:
        raise ValueError("expected a small positive integer alias")
    return value


def _peer_window(
    data: object, first: int, last: int, end: int, declared: str
) -> tuple[str, dict[str, object]]:
    window = _fields(data, "owner", "session", "uncertainty_ms", "coverage_ms", "events")
    owner = _alias(window["owner"])
    session = _alias(window["session"])
    skew = _ms(window["uncertainty_ms"])
    coverage = window["coverage_ms"]
    complete = False
    if coverage is not None:
        if not isinstance(coverage, list) or len(coverage) != 2:
            raise ValueError("expected capture bounds or null")
        start_ms, end_ms = map(_ms, coverage)
        if start_ms >= end_ms:
            raise ValueError("invalid capture bounds")
        complete = start_ms + skew <= first and end_ms - skew >= end

    events = window["events"]
    if not isinstance(events, list) or len(events) > 4096:
        raise ValueError("expected at most 4096 peer events")
    connected: dict[int, int] = {}
    closed: set[int] = set()
    lifetimes: list[int] = []
    failures: list[int] = []
    seen: set[tuple[int, str, int | None]] = set()
    ambiguous = connects = disconnects = 0
    unresolved_at_start = False
    previous = -1
    for event in events:
        if not isinstance(event, list) or len(event) != 5:
            raise ValueError("expected [ms, session, owner, kind, link]")
        timestamp, generation, peer, kind, link = event
        stamp = _ms(timestamp)
        if stamp < previous:
            raise ValueError("peer events must be in time order")
        previous = stamp
        if kind == "forward_failed":
            if link is not None:
                raise ValueError("forwarding failures require a null link")
        elif kind in ("connected", "disconnected"):
            link = _alias(link)
        else:
            raise ValueError("invalid native peer event kind")
        if coverage is not None and not start_ms <= stamp <= end_ms:
            raise ValueError("peer event outside capture bounds")
        if _alias(generation) != session:
            raise ValueError("peer evidence must cover one native session")
        if _alias(peer) != owner:
            continue
        key = (stamp, kind, link)
        if key in seen:
            raise ValueError("indistinguishable owner events")
        seen.add(key)
        overlaps = stamp + skew >= first and stamp - skew <= end
        inside = stamp - skew >= first and stamp + skew <= end
        if overlaps and not inside:
            ambiguous += 1
        if kind == "forward_failed":
            if inside:
                failures.append(stamp - last)
        elif kind == "connected":
            if link in connected or link in closed:
                raise ValueError("reused peer connection alias")
            connected[link] = stamp
            if inside:
                connects += 1
        else:
            if link in closed:
                raise ValueError("duplicate peer disconnect")
            closed.add(link)
            began = connected.pop(link, None)
            if inside:
                disconnects += 1
                if began is not None and stamp > began:
                    lifetimes.append(stamp - began)
        if stamp + skew < first:
            unresolved_at_start = bool(closed) and not connected

    effective = declared
    if failures:
        effective = "fault"
    elif declared == "clear" and (
        not complete or ambiguous or connects or disconnects or unresolved_at_start
    ):
        effective = "unknown"
    return effective, {
        "declared": declared,
        "uncertainty_ms": skew,
        "coverage_complete": complete,
        "boundary_events": ambiguous,
        "unresolved_disconnect_at_start": unresolved_at_start,
        "connects": connects,
        "disconnects": disconnects,
        "link_lifetimes_ms": lifetimes,
        "forward_failure_offsets_ms": failures,
    }


def compare(data: object) -> dict[str, object]:
    fields = ["kind", "max_gap_ms", "limit_ms", "network", "peers", "wired", "mesh"]
    if isinstance(data, dict) and "peer_window" in data:
        fields.append("peer_window")
    record = _fields(data, *fields)
    kind = record["kind"]
    gap = _ms(record["max_gap_ms"])
    limit = _ms(record["limit_ms"])
    if not 0 < gap <= limit or gap >= STABILITY_MS:
        raise ValueError("observation gap must fit both timing windows")
    if (kind == "step" and limit != 3000) or (kind == "burst" and limit != 5000):
        raise ValueError("keep original step/burst thresholds")
    health = (record["network"], record["peers"])
    if any(value not in ("clear", "fault", "unknown") for value in health):
        raise ValueError("expected clear, fault or unknown health")
    wired = _fields(record["wired"], "requests", "primary")
    mesh = _fields(record["mesh"], "requests", "primary", "independent", "accepted_ms")
    local = _samples(wired["requests"])
    remote = _samples(mesh["requests"])
    if [row[1:] for row in local] != [row[1:] for row in remote]:
        raise ValueError("wired and mesh request sequences differ")
    local_target = _target(kind, local)
    remote_target = _target(kind, remote)
    primary = _samples(mesh["primary"])
    accepted = mesh["accepted_ms"]
    hold_covered = None
    if accepted is not None:
        if not remote_target.ms <= _ms(accepted) <= primary[-1].ms:
            raise ValueError("acceptance outside final mesh request window")
        hold_covered = primary[-1].ms >= accepted + HOLD_MS
    independent = mesh["independent"]
    observer = None if independent is None else _samples(independent)
    peers = record["peers"]
    evidence: dict[str, object] = {}
    if "peer_window" in record:
        end = max(primary[-1].ms, observer[-1].ms if observer else 0)
        peers, evidence["peer_window"] = _peer_window(
            record["peer_window"], remote[0].ms, remote_target.ms, end, peers
        )
    health = (record["network"], peers)
    return {
        "kind": kind,
        "limit_ms": limit,
        "max_gap_ms": gap,
        "network": record["network"],
        "peers": peers,
        "confounded": True if "fault" in health else None if "unknown" in health else False,
        **evidence,
        "wired_primary": _display(_samples(wired["primary"]), local, local_target, limit, gap),
        "mesh_primary": _display(primary, remote, remote_target, limit, gap),
        "mesh_hold_covered": hold_covered,
        "mesh_independent": None
        if observer is None
        else _display(observer, remote, remote_target, limit, gap),
    }


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate field")
    return result


def main() -> int:
    try:
        report = compare(json.load(sys.stdin, object_pairs_hook=_unique))
    except (ValueError, RecursionError) as error:
        print(f"Invalid trace: {error}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
