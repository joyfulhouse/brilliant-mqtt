"""Synthetic bus-log lines for the #225 peer churn summariser.

The failure wording follows the phrases quoted in #225. The connect and
disconnect lines are invented for these tests only and parsed with explicit
patterns, as an operator would after checking their own log.
"""

from __future__ import annotations

import io
import json
import re
import stat
import sys
from pathlib import Path

import pytest

from tools import summarize_peer_churn as tool
from tools.check_responsiveness import _peer_window
from tools.summarize_peer_churn import parse_timestamp, scan, summarize

PEER_A = "a1b2c3d4e5f60718"
PEER_B = "ffeeddccbbaa0099"
HOST = "panel-hostname-secret"
CONNECT = r"peer (?P<peer>\w+) connected link=(?P<link>\d+)"
DISCONNECT = r"peer (?P<peer>\w+) disconnected link=(?P<link>\d+)"


def _line(stamp: str, message: str) -> str:
    return f"2026-10-26T20:{stamp}+0000 {HOST} message_bus[4242]: {message}\n"


LOG = [
    _line("48:00.000000", "starting"),
    _line("48:01.000000", f"peer {PEER_A} connected link=7"),
    _line("48:01.130000", f"peer {PEER_A} disconnected link=7"),
    _line("48:01.200000", f"NoConnectionError: No available client for peer {PEER_A}"),
    _line("48:01.201000", f"Could not forward request to owning device {PEER_A}"),
    _line("48:02.000000", f"peer {PEER_B} connected link=8"),
    _line("48:03.000000", f"peer {PEER_A} connected link=9"),
    _line("48:03.140000", f"peer {PEER_A} disconnected link=9"),
    _line("48:05.500000", f"Could not forward request to owning device '{PEER_A}'"),
    _line("48:06.000000", f"peer {PEER_B} disconnected link=8"),
    _line("48:10.000000", "done"),
]


def _patterns(links: bool = True) -> dict[str, re.Pattern[str]]:
    patterns = {
        "no_client": tool.compile_pattern(tool.DEFAULT_NO_CLIENT, "no-client"),
        "forward_failed": tool.compile_pattern(tool.DEFAULT_FORWARD_FAILED, "forward-failed"),
    }
    if links:
        patterns["connected"] = tool.compile_pattern(CONNECT, "connect")
        patterns["disconnected"] = tool.compile_pattern(DISCONNECT, "disconnect")
    return patterns


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("2026-10-26T20:48:01.130000+0000 host x", 1_793_047_681_130_000),
        ("2026-10-26T22:48:01.13+02:00 host x", 1_793_047_681_130_000),
        ("2026-10-26T20:48:01Z host x", 1_793_047_681_000_000),
        ("[ 1234.567890] host x", 1_234_567_890),
        ("1793047681.130000 host x", 1_793_047_681_130_000),
        ("Oct 26 20:48:01 host x", None),
        ("2026-13-40T20:48:01 host x", None),
    ],
)
def test_parse_timestamp(line: str, expected: int | None) -> None:
    assert parse_timestamp(line) == expected


def test_summary_counts_incidents_links_and_offsets() -> None:
    report, key = summarize(scan(LOG, _patterns()), incident_ms=1000)
    assert key == {1: PEER_A, 2: PEER_B}
    assert report["lines"] == len(LOG)
    assert report["span_ms"] == 10_000
    peers = report["peers"]
    assert isinstance(peers, list)
    first, second = peers
    assert first == {
        "peer": 1,
        "no_client_lines": 1,
        "forward_failed_lines": 2,
        "failure_incidents": 2,
        "first_failure_ms": 1200,
        "last_failure_ms": 5500,
        "connects": 2,
        "disconnects": 2,
        "unpaired_disconnects": 0,
        "link_lifetime_ms": {"count": 2, "min": 130, "median": 130, "max": 140},
        "first_ms": 1000,
        "last_ms": 5500,
    }
    assert second["link_lifetime_ms"] == {"count": 1, "min": 4000, "median": 4000, "max": 4000}
    assert second["failure_incidents"] == 0


def test_report_never_contains_raw_ids_or_hosts() -> None:
    report, _ = summarize(
        scan(LOG, _patterns()),
        incident_ms=1000,
        owner=PEER_A,
        origin_us=parse_timestamp(LOG[0]),
        uncertainty_ms=10,
    )
    text = json.dumps(report)
    for secret in (PEER_A, PEER_B, HOST, "4242"):
        assert secret not in text


def test_peer_window_feeds_the_responsiveness_checker() -> None:
    report, _ = summarize(
        scan(LOG, _patterns()),
        incident_ms=1000,
        owner=PEER_A,
        origin_us=parse_timestamp(LOG[0]),
        uncertainty_ms=10,
        coverage_complete=True,
    )
    window = report["peer_window"]
    assert window == {
        "owner": 1,
        "session": 1,
        "uncertainty_ms": 10,
        "coverage_ms": [0, 10_000],
        "events": [
            [1000, 1, 1, "connected", 1],
            [1130, 1, 1, "disconnected", 1],
            [1200, 1, 1, "forward_failed", None],
            [3000, 1, 1, "connected", 2],
            [3140, 1, 1, "disconnected", 2],
            [5500, 1, 1, "forward_failed", None],
        ],
    }
    assert report["owner_peer"] == 1
    # The trace's mesh requests span 900..1100 ms, observed through 9000 ms.
    peers, evidence = _peer_window(window, 900, 1100, 9000, "clear")
    assert peers == "fault"
    assert evidence["link_lifetimes_ms"] == [130, 140]
    assert evidence["forward_failure_offsets_ms"] == [100, 4400]


def test_events_before_origin_are_dropped_and_counted() -> None:
    report, _ = summarize(
        scan(LOG, _patterns()),
        incident_ms=1000,
        owner=PEER_A,
        origin_us=parse_timestamp(LOG[6]),
        uncertainty_ms=0,
    )
    assert report["owner_events_before_origin"] == 3  # merged failure line adds none
    window = report["peer_window"]
    assert isinstance(window, dict)
    assert window["coverage_ms"] is None
    assert window["events"][0] == [0, 1, 1, "connected", 1]


def test_unknown_owner_yields_an_empty_window() -> None:
    report, _ = summarize(
        scan(LOG, _patterns()), incident_ms=1000, owner="unseen", origin_us=0, uncertainty_ms=5
    )
    assert report["owner_peer"] is None
    window = report["peer_window"]
    assert isinstance(window, dict)
    assert window["events"] == []


def test_failures_only_without_link_patterns() -> None:
    report, _ = summarize(scan(LOG, _patterns(links=False)), incident_ms=1000)
    peers = report["peers"]
    assert isinstance(peers, list)
    assert len(peers) == 1
    assert peers[0]["connects"] == 0
    assert peers[0]["failure_incidents"] == 2


def test_incident_window_merges_traceback_lines() -> None:
    report, _ = summarize(scan(LOG, _patterns()), incident_ms=10_000)
    peers = report["peers"]
    assert isinstance(peers, list)
    assert peers[0]["failure_incidents"] == 1


def test_links_without_ids_pair_only_unambiguously() -> None:
    connect = tool.compile_pattern(r"peer (?P<peer>\w+) connected", "connect")
    disconnect = tool.compile_pattern(r"peer (?P<peer>\w+) disconnected", "disconnect")
    lines = [
        _line("00:00.000000", f"peer {PEER_A} connected"),
        _line("00:00.100000", f"peer {PEER_A} disconnected"),
        _line("00:01.000000", f"peer {PEER_A} connected"),
        _line("00:01.050000", f"peer {PEER_A} connected"),
        _line("00:01.200000", f"peer {PEER_A} disconnected"),  # two open: ambiguous
        _line("00:02.000000", f"peer {PEER_A} disconnected"),  # nothing open
    ]
    report, _ = summarize(
        scan(lines, {"connected": connect, "disconnected": disconnect}), incident_ms=1000
    )
    peers = report["peers"]
    assert isinstance(peers, list)
    assert peers[0]["link_lifetime_ms"]["count"] == 1
    assert peers[0]["unpaired_disconnects"] == 2


def test_untimed_and_out_of_order_lines_are_reported() -> None:
    lines = [
        _line("48:05.000000", "x"),
        _line("48:01.000000", f"Could not forward request to owning device {PEER_A}"),
        f"Could not forward request to owning device {PEER_B}\n",
    ]
    report, key = summarize(scan(lines, _patterns(links=False)), incident_ms=1000)
    assert report["untimed_matches"] == 1
    assert report["out_of_order_lines"] == 1
    assert list(key.values()) == [PEER_A]


def test_pattern_without_peer_group_is_rejected() -> None:
    with pytest.raises(ValueError, match="peer"):
        tool.compile_pattern(r"connected (\w+)", "connect")


def _run(monkeypatch: pytest.MonkeyPatch, argv: list[str], text: str) -> tuple[int, str, str]:
    monkeypatch.setattr(sys, "stdin", io.StringIO(text))
    out, err = io.StringIO(), io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)
    return tool.main(argv), out.getvalue(), err.getvalue()


def test_main_from_stdin_with_alias_key(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    key_path = tmp_path / "aliases.json"
    code, out, _ = _run(
        monkeypatch,
        [
            "--connect",
            CONNECT,
            "--disconnect",
            DISCONNECT,
            "--owner",
            PEER_A,
            "--origin",
            "2026-10-26T20:48:00.000000+0000",
            "--uncertainty-ms",
            "10",
            "--alias-key",
            str(key_path),
        ],
        "".join(LOG),
    )
    assert code == 0
    assert PEER_A not in out and HOST not in out
    report = json.loads(out)
    assert report["patterns"] == {"no_client": False, "forward_failed": False, "links": True}
    assert len(report["peer_window"]["events"]) == 6
    assert json.loads(key_path.read_text()) == {"1": PEER_A, "2": PEER_B}
    assert stat.S_IMODE(key_path.stat().st_mode) == 0o600
    # Never overwrite an existing key file.
    code, _, err = _run(monkeypatch, ["--alias-key", str(key_path)], "")
    assert code == 2
    assert "exists" in err


def test_main_reads_a_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = tmp_path / "bus.log"
    path.write_text("".join(LOG))
    code, out, _ = _run(monkeypatch, ["--file", str(path)], "")
    assert code == 0
    assert json.loads(out)["peers"][0]["failure_incidents"] == 2


@pytest.mark.parametrize(
    "argv",
    [
        ["--connect", CONNECT],
        ["--owner", PEER_A],
        ["--owner", PEER_A, "--origin", "yesterday", "--uncertainty-ms", "5"],
        ["--incident-ms", "0"],
        ["--connect", "(", "--disconnect", DISCONNECT],
    ],
)
def test_main_rejects_bad_arguments_without_echoing_ids(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    code, out, err = _run(monkeypatch, argv, "".join(LOG))
    assert code == 2
    assert out == ""
    assert PEER_A not in err


def test_ambiguous_linkless_disconnect_never_claims_a_lifetime() -> None:
    connect = tool.compile_pattern(r"peer (?P<peer>\w+) up", "connect")
    disconnect = tool.compile_pattern(r"peer (?P<peer>\w+) down", "disconnect")
    lines = [
        _line("00:00.000000", f"peer {PEER_A} up"),
        _line("00:01.000000", f"peer {PEER_A} up"),
        _line("00:05.000000", f"peer {PEER_A} down"),
    ]
    report, _ = summarize(
        scan(lines, {"connected": connect, "disconnected": disconnect}),
        incident_ms=1000,
        owner=PEER_A,
        origin_us=parse_timestamp(lines[0]),
        uncertainty_ms=0,
    )
    window = report["peer_window"]
    assert isinstance(window, dict)
    assert window["events"] == [
        [0, 1, 1, "connected", 1],
        [1000, 1, 1, "connected", 2],
        [5000, 1, 1, "disconnected", 3],
    ]
    _, evidence = _peer_window(window, 0, 0, 6000, "clear")
    assert evidence["link_lifetimes_ms"] == []


def test_default_ids_drop_trailing_punctuation() -> None:
    lines = [
        _line("00:00.000000", f"No available client for peer {PEER_A}."),
        _line("00:05.000000", f"Could not forward request to owning device {PEER_A}: timeout"),
        _line("00:09.000000", f"No available client for peer {PEER_A}"),
    ]
    _, key = summarize(scan(lines, _patterns(links=False)), incident_ms=1000)
    assert key == {1: PEER_A}


def test_timestamp_formats_are_reported() -> None:
    lines = [*LOG, "[ 12.500000] host x\n"]
    report, _ = summarize(scan(lines, _patterns()), incident_ms=1000)
    assert report["timestamp_formats"] == ["iso", "monotonic"]


def test_main_rejects_an_origin_in_another_format(monkeypatch: pytest.MonkeyPatch) -> None:
    argv = ["--owner", PEER_A, "--origin", "[ 12.500000]", "--uncertainty-ms", "5"]
    code, out, err = _run(monkeypatch, argv, "".join(LOG))
    assert code == 2
    assert out == ""
    assert "format" in err
