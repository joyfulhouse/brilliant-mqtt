"""Summarise native bus peer failures and churn from an exported log (#225), redacted.

Read an already exported mesh-leader bus log from ``--file`` or stdin and
print per-peer counts under aliases ``1..n`` (first appearance order). Raw
peer IDs never appear in the report::

    journalctl -o short-iso-precise -u <bus-unit> --since ... --until ... > bus.log
    python3 tools/summarize_peer_churn.py --file bus.log

Line patterns are **assumptions to validate** against your own log, not a
documented Brilliant format. Two failure patterns default to the wording
quoted in #225 (``No available client for peer <id>`` and ``Could not
forward request to owning device <id>``). Connect and disconnect lines have
no default: pass ``--connect`` and ``--disconnect`` regular expressions with
a named ``peer`` group, and optionally a ``link`` group that identifies one
connection. Each line needs a leading timestamp: ``short-iso-precise``,
``short-unix`` or ``short-monotonic`` journal output.

With ``--owner <id> --origin <timestamp> --uncertainty-ms N`` the report
also carries a ``peer_window`` for one owner in the shape that
``tools/check_responsiveness.py`` accepts (session and owner alias 1). Its
offsets are milliseconds after ``--origin``, which must be the log timestamp
of the paired trace's 0 ms. ``--alias-key PATH`` writes the private alias to
ID mapping to a new 0600 file; keep it out of public evidence.

Standalone and stdlib-only (Python 3.10). Nothing is sent or executed.
Exit status: 0 report printed, 2 invalid input or arguments.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple, TextIO

SCHEMA = "brilliant-peer-churn/1"
# The ID never ends in sentence punctuation: "<id>." and "<id>:" are "<id>".
_ID = r"""[\s:'"=#]*(?P<peer>[^\s,;'"()\[\]]*[^\s,;'"()\[\].:!?])"""
DEFAULT_NO_CLIENT = r"No available client for peer" + _ID
DEFAULT_FORWARD_FAILED = r"Could not forward request to owning device" + _ID
MAX_LINE = 65536
MAX_PEERS = 65535
MAX_WINDOW_EVENTS = 4096
_ISO = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:[.,](\d{1,9}))?(Z|[+-]\d{2}:?\d{2})?"
)
_MONOTONIC = re.compile(r"\[\s*(\d+)\.(\d{1,9})\]")
_UNIX = re.compile(r"(\d{9,12})\.(\d{1,9})(?=\s)")


def _fraction_us(digits: str | None) -> int:
    return int((digits or "0").ljust(6, "0")[:6])


def parse_timestamp(line: str) -> int | None:
    """Microseconds encoded by a leading journal timestamp, or None."""
    parsed = _timestamp(line)
    return None if parsed is None else parsed[0]


def _timestamp(line: str) -> tuple[int, str] | None:
    """(microseconds, format name) of a leading journal timestamp, or None."""
    iso = _ISO.match(line)
    if iso:
        year, month, day, hour, minute, second = (int(part) for part in iso.groups()[:6])
        try:
            moment = datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)
        except ValueError:
            return None
        offset = 0
        zone = iso.group(8)
        if zone and zone != "Z":
            digits = zone[1:].replace(":", "")
            offset = (int(digits[:2]) * 60 + int(digits[2:])) * 60
            offset = -offset if zone[0] == "-" else offset
        seconds = int(moment.timestamp()) - offset
        return seconds * 1_000_000 + _fraction_us(iso.group(7)), "iso"
    for name, pattern in (("monotonic", _MONOTONIC), ("unix", _UNIX)):
        match = pattern.match(line)
        if match:
            return int(match.group(1)) * 1_000_000 + _fraction_us(match.group(2)), name
    return None


def compile_pattern(source: str, name: str) -> re.Pattern[str]:
    try:
        pattern = re.compile(source)
    except re.error as error:
        raise ValueError(f"invalid --{name} pattern: {error}") from None
    if "peer" not in pattern.groupindex:
        raise ValueError(f"--{name} pattern needs a named (?P<peer>...) group")
    return pattern


class Event(NamedTuple):
    us: int
    order: int
    kind: str  # no_client, forward_failed, connected, disconnected
    peer: str
    link: str | None


@dataclass
class _Peer:
    alias: int
    no_client: int = 0
    forward_failed: int = 0
    incidents: list[int] = field(default_factory=list)
    connects: int = 0
    disconnects: int = 0
    unpaired_disconnects: int = 0
    lifetimes: list[int] = field(default_factory=list)
    times: list[int] = field(default_factory=list)


class Parsed(NamedTuple):
    events: list[Event]
    lines: int
    first_us: int | None
    last_us: int | None
    untimed_matches: int
    out_of_order: int
    skipped_long: int
    formats: frozenset[str]


def scan(lines: Iterable[str], patterns: dict[str, re.Pattern[str]]) -> Parsed:
    """Extract matching events from log lines. Only regex groups are kept."""
    events: list[Event] = []
    count = untimed = disorder = skipped = 0
    first: int | None = None
    last: int | None = None
    previous: int | None = None
    formats: set[str] = set()
    for line in lines:
        count += 1
        if len(line) > MAX_LINE:
            skipped += 1
            continue
        timed = _timestamp(line)
        stamp: int | None = None
        if timed is not None:
            stamp, style = timed
            formats.add(style)
            if previous is not None and stamp < previous:
                disorder += 1
            previous = stamp
            first = stamp if first is None else min(first, stamp)
            last = stamp if last is None else max(last, stamp)
        for kind, pattern in patterns.items():
            match = pattern.search(line)
            if match is None:
                continue
            if stamp is None:
                untimed += 1
                break
            link = match.groupdict().get("link")
            events.append(Event(stamp, len(events), kind, match.group("peer"), link))
            break
    events.sort()
    return Parsed(events, count, first, last, untimed, disorder, skipped, frozenset(formats))


def _ms(us: int) -> int:
    return us // 1000


def _stats(values: list[int]) -> dict[str, int | None]:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0, "min": None, "median": None, "max": None}
    return {
        "count": len(ordered),
        "min": ordered[0],
        "median": ordered[(len(ordered) - 1) // 2],
        "max": ordered[-1],
    }


class _Links:
    """Pair connect and disconnect edges; give every connection a fresh alias."""

    def __init__(self) -> None:
        self.next_alias = 0
        self.open: dict[str, dict[str | None, tuple[int | None, int]]] = {}

    def fresh(self) -> int:
        self.next_alias += 1
        return self.next_alias

    def connect(self, event: Event) -> int:
        alias = self.fresh()
        links = self.open.setdefault(event.peer, {})
        # Without link IDs a second open connection makes the next disconnect
        # ambiguous: it gets no start. A reused raw link ID replaces the old edge.
        start = None if event.link is None and None in links else event.us
        links[event.link] = (start, alias)
        return alias

    def disconnect(self, event: Event) -> tuple[int, int | None]:
        """(link alias, start us or None) for a disconnect edge."""
        links = self.open.get(event.peer, {})
        if event.link is not None:
            found = links.pop(event.link, None)
        elif len(links) == 1:
            found = links.pop(next(iter(links)))
        else:  # unknown or ambiguous start: never guess by nearest timestamp
            links.clear()
            found = None
        if found is None or found[0] is None:
            # No provable start: a fresh alias, so no consumer can pair it.
            return self.fresh(), None
        return found[1], found[0]


def summarize(
    parsed: Parsed,
    *,
    incident_ms: int,
    owner: str | None = None,
    origin_us: int | None = None,
    uncertainty_ms: int | None = None,
    coverage_complete: bool = False,
    custom: dict[str, bool] | None = None,
) -> tuple[dict[str, object], dict[int, str]]:
    """Return the redacted report and the private alias key."""
    peers: dict[str, _Peer] = {}
    links = _Links()
    window: list[list[object]] = []
    window_links: dict[int, int] = {}  # global link alias -> record-local alias
    before_origin = 0
    incident_us = incident_ms * 1000
    open_incident: dict[str, int] = {}
    for event in parsed.events:
        peer = peers.get(event.peer)
        if peer is None:
            if len(peers) >= MAX_PEERS:
                raise ValueError("too many distinct peers")
            peer = peers[event.peer] = _Peer(len(peers) + 1)
        peer.times.append(event.us)
        record: tuple[str, int | None] | None = None
        if event.kind in ("no_client", "forward_failed"):
            if event.kind == "no_client":
                peer.no_client += 1
            else:
                peer.forward_failed += 1
            start = open_incident.get(event.peer)
            if start is None or event.us - start >= incident_us:
                open_incident[event.peer] = event.us
                peer.incidents.append(event.us)
                record = ("forward_failed", None)
        elif event.kind == "connected":
            peer.connects += 1
            record = ("connected", links.connect(event))
        else:
            peer.disconnects += 1
            alias, began = links.disconnect(event)
            if began is None:
                peer.unpaired_disconnects += 1
            elif event.us > began:
                peer.lifetimes.append(_ms(event.us - began))
            record = ("disconnected", alias)
        if owner is not None and event.peer == owner and record is not None:
            assert origin_us is not None
            if event.us < origin_us:
                before_origin += 1
            else:
                link = record[1]
                if link is not None:
                    link = window_links.setdefault(link, len(window_links) + 1)
                window.append([_ms(event.us - origin_us), 1, 1, record[0], link])
    base = parsed.first_us or 0
    rows: list[dict[str, object]] = []
    for peer in peers.values():
        rows.append(
            {
                "peer": peer.alias,
                "no_client_lines": peer.no_client,
                "forward_failed_lines": peer.forward_failed,
                "failure_incidents": len(peer.incidents),
                "first_failure_ms": _ms(peer.incidents[0] - base) if peer.incidents else None,
                "last_failure_ms": _ms(peer.incidents[-1] - base) if peer.incidents else None,
                "connects": peer.connects,
                "disconnects": peer.disconnects,
                "unpaired_disconnects": peer.unpaired_disconnects,
                "link_lifetime_ms": _stats(peer.lifetimes),
                "first_ms": _ms(min(peer.times) - base),
                "last_ms": _ms(max(peer.times) - base),
            }
        )
    report: dict[str, object] = {
        "schema": SCHEMA,
        "lines": parsed.lines,
        "skipped_long_lines": parsed.skipped_long,
        "untimed_matches": parsed.untimed_matches,
        "out_of_order_lines": parsed.out_of_order,
        "timestamp_formats": sorted(parsed.formats),
        "span_ms": None
        if parsed.first_us is None or parsed.last_us is None
        else _ms(parsed.last_us - parsed.first_us),
        "incident_ms": incident_ms,
        "patterns": custom or {},
        "peers": rows,
    }
    if owner is not None:
        assert origin_us is not None and uncertainty_ms is not None
        if len(window) > MAX_WINDOW_EVENTS:
            raise ValueError(f"owner has more than {MAX_WINDOW_EVENTS} events after --origin")
        coverage: list[int] | None = None
        if coverage_complete and parsed.first_us is not None and parsed.last_us is not None:
            end = _ms(parsed.last_us - origin_us)
            if end <= 0:
                raise ValueError("log ends before --origin")
            coverage = [max(0, _ms(parsed.first_us - origin_us)), end]
        owned = peers.get(owner)
        report["owner_peer"] = owned.alias if owned else None
        report["owner_events_before_origin"] = before_origin
        report["peer_window"] = {
            "owner": 1,
            "session": 1,
            "uncertainty_ms": uncertainty_ms,
            "coverage_ms": coverage,
            "events": window,
        }
    return report, {peer.alias: raw for raw, peer in peers.items()}


def write_alias_key(path: Path, key: dict[int, str]) -> None:
    """Create *path* (never overwrite) with mode 0600 and the private mapping."""
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        json.dump({str(alias): raw for alias, raw in key.items()}, handle, indent=2)
        handle.write("\n")


def _nonnegative(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected an integer") from None
    if not 0 <= number <= 86_400_000:
        raise argparse.ArgumentTypeError("expected 0..86400000")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Redacted #225 summary of native bus peer failures and churn."
    )
    parser.add_argument("--file", type=Path, help="exported log (default: stdin)")
    parser.add_argument("--no-client", default=DEFAULT_NO_CLIENT, help="regex, (?P<peer>)")
    parser.add_argument("--forward-failed", default=DEFAULT_FORWARD_FAILED, help="regex")
    parser.add_argument("--connect", help="regex with (?P<peer>) and optional (?P<link>)")
    parser.add_argument("--disconnect", help="regex with (?P<peer>) and optional (?P<link>)")
    parser.add_argument("--incident-ms", type=_nonnegative, default=1000)
    parser.add_argument("--owner", help="raw owner peer ID for a peer_window (never printed)")
    parser.add_argument("--origin", help="log timestamp of the trace's 0 ms")
    parser.add_argument("--uncertainty-ms", type=_nonnegative)
    parser.add_argument(
        "--coverage-complete",
        action="store_true",
        help="assert the log is one uninterrupted native session with no gaps",
    )
    parser.add_argument("--alias-key", type=Path, help="write private alias mapping here")
    return parser


def _run(arguments: argparse.Namespace, stream: TextIO) -> dict[str, object]:
    if arguments.incident_ms < 1:
        raise ValueError("--incident-ms must be at least 1")
    if (arguments.connect is None) != (arguments.disconnect is None):
        raise ValueError("--connect and --disconnect go together")
    window_args = (arguments.owner, arguments.origin, arguments.uncertainty_ms)
    if any(value is not None for value in window_args) and None in window_args:
        raise ValueError("--owner, --origin and --uncertainty-ms go together")
    origin: tuple[int, str] | None = None
    if arguments.origin is not None:
        origin = _timestamp(arguments.origin + " ")
        if origin is None:
            raise ValueError("unrecognised --origin timestamp")
    if arguments.alias_key is not None and arguments.alias_key.exists():
        raise ValueError("--alias-key file already exists")
    sources = {
        "no_client": arguments.no_client,
        "forward_failed": arguments.forward_failed,
        "connected": arguments.connect,
        "disconnected": arguments.disconnect,
    }
    patterns = {
        kind: compile_pattern(source, kind.replace("_", "-"))
        for kind, source in sources.items()
        if source is not None
    }
    custom = {
        "no_client": arguments.no_client != DEFAULT_NO_CLIENT,
        "forward_failed": arguments.forward_failed != DEFAULT_FORWARD_FAILED,
        "links": arguments.connect is not None,
    }
    parsed = scan(stream, patterns)
    if origin is not None:
        if len(parsed.formats) > 1:
            raise ValueError("log mixes timestamp formats; cannot align --origin")
        if parsed.formats and origin[1] not in parsed.formats:
            raise ValueError("--origin format differs from the log's timestamp format")
    report, key = summarize(
        parsed,
        incident_ms=arguments.incident_ms,
        owner=arguments.owner,
        origin_us=None if origin is None else origin[0],
        uncertainty_ms=arguments.uncertainty_ms,
        coverage_complete=arguments.coverage_complete,
        custom=custom,
    )
    if arguments.alias_key is not None:
        write_alias_key(arguments.alias_key, key)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        if arguments.file is None:
            report = _run(arguments, sys.stdin)
        else:
            with open(arguments.file, encoding="utf-8", errors="replace") as handle:
                report = _run(arguments, handle)
    except (OSError, ValueError) as error:
        # Messages name arguments only, never log content or peer IDs.
        reason = error.strerror if isinstance(error, OSError) else str(error)
        print(f"Invalid input: {reason}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
