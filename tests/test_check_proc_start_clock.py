"""Synthetic /proc trees and clock readings for the #143 start-clock checker.

The fixtures prove parsing, verdict and redaction logic. The one live test
only checks the safety direction on whatever host runs the suite; it proves
nothing about a Brilliant panel's kernel.
"""

from __future__ import annotations

import io
import json
import os
import sys
from pathlib import Path

import pytest

from tools import check_proc_start_clock as checker
from tools.check_proc_start_clock import Probe, evaluate, parse_start_ticks, scan

SECRET_COMM = "panel-hostname-secret"


def _stat(pid: int, comm: str, start: int) -> str:
    # Fields after "(comm)": state is field 3, starttime is field 22.
    rest = ["S"] + ["0"] * 18 + [str(start)] + ["0"] * 30
    return f"{pid} ({comm}) " + " ".join(rest) + "\n"


def _tree(root: Path, rows: dict[str, str]) -> Path:
    for name, text in rows.items():
        directory = root / name
        directory.mkdir(parents=True)
        (directory / "stat").write_text(text)
    return root


def test_parse_start_ticks_reads_field_22() -> None:
    assert parse_start_ticks(_stat(42, "bash", 123456)) == 123456


def test_parse_start_ticks_survives_hostile_comm() -> None:
    text = _stat(7, ") 1 2 3 (x) S 9", 777)
    assert parse_start_ticks(text) == 777


@pytest.mark.parametrize(
    "text",
    ["", "42 bash S 1", "42 (bash) S 1 2", _stat(1, "x", 5).replace(" 5 ", " -5 ")],
)
def test_parse_start_ticks_rejects_malformed(text: str) -> None:
    with pytest.raises(ValueError):
        parse_start_ticks(text)


def test_scan_counts_numeric_entries_only_and_tolerates_races(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        {
            "1": _stat(1, SECRET_COMM, 10),
            "200": _stat(200, "worker", 900),
            "self": _stat(3, "self", 1),
            "300": "garbage",
        },
    )
    (root / "400").mkdir()  # exited between listing and reading: no stat file
    starts, unreadable, skipped = scan(root, limit=100)
    assert sorted(starts) == [10, 900]
    assert unreadable == 2
    assert skipped == 0


def test_scan_honours_limit(tmp_path: Path) -> None:
    root = _tree(tmp_path, {str(pid): _stat(pid, "p", pid) for pid in range(1, 11)})
    starts, unreadable, skipped = scan(root, limit=4)
    assert len(starts) == 4
    assert unreadable == 0
    assert skipped == 6


def _report(
    *,
    hz: int | None = 100,
    probes: list[Probe] | None = None,
    probe_errors: int = 0,
    scan_starts: list[int] | None = None,
    scan_skipped: int = 0,
) -> dict[str, object]:
    return evaluate(
        hz=hz,
        probes=[Probe(before_s=50.0, after_s=50.002, ticks=4999)] if probes is None else probes,
        probe_errors=probe_errors,
        scan_starts=[100, 4999] if scan_starts is None else scan_starts,
        scan_unreadable=0,
        scan_skipped=scan_skipped,
        now_s=50.01,
        boot_offset_s=0.0,
    )


def test_consistent_clocks_pass() -> None:
    report = _report()
    assert report["verdict"] == "pass"
    assert report["reasons"] == []
    probe = report["probe"]
    assert isinstance(probe, dict)
    assert probe["start_after_monotonic"] == 0
    assert probe["bound_before_start"] == 0
    assert probe["max_start_minus_after_s"] == pytest.approx(-0.012)
    assert probe["min_bound_minus_before_s"] == pytest.approx(0.0)
    assert probe["max_fork_window_s"] == pytest.approx(0.002)


def test_partial_runs_cannot_pass() -> None:
    report = _report(probe_errors=1)
    assert report["verdict"] == "inconclusive"
    assert report["reasons"] == ["probe_errors"]
    report = _report(scan_skipped=3)
    assert report["verdict"] == "inconclusive"
    assert report["reasons"] == ["scan_truncated"]
    scanned = report["scan"]
    assert isinstance(scanned, dict)
    assert scanned["skipped"] == 3
    # A violation still fails a partial run.
    report = _report(probes=[Probe(50.0, 50.002, 5500)], probe_errors=1)
    assert report["verdict"] == "fail"


def test_probe_counts_pipe_exhaustion_as_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_descriptors() -> tuple[int, int]:
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(os, "pipe", no_descriptors)
    assert checker.probe(2) == ([], 2)


def test_start_tick_ahead_of_monotonic_fails() -> None:
    # A boot-based clock 5 s ahead of CLOCK_MONOTONIC (for example after suspend).
    report = _report(probes=[Probe(before_s=50.0, after_s=50.002, ticks=5500)])
    assert report["verdict"] == "fail"
    assert report["reasons"] == ["start_tick_after_monotonic"]


def test_start_bound_behind_monotonic_fails() -> None:
    # (ticks + 1) / HZ below the monotonic reading taken before the fork would
    # make the watchdog's origin gate reject a genuine crash loop.
    report = _report(probes=[Probe(before_s=50.0, after_s=50.002, ticks=4900)])
    assert report["verdict"] == "fail"
    assert report["reasons"] == ["start_bound_before_monotonic"]


def test_process_started_in_the_future_fails() -> None:
    report = _report(scan_starts=[100, 6000])
    assert report["verdict"] == "fail"
    assert report["reasons"] == ["process_start_after_now"]
    scanned = report["scan"]
    assert isinstance(scanned, dict)
    assert scanned["start_after_now"] == 1


def test_unknown_tick_rate_is_inconclusive() -> None:
    report = _report(hz=None)
    assert report["verdict"] == "inconclusive"
    assert report["reasons"] == ["clock_tick_rate_unavailable"]


def test_no_probe_samples_is_inconclusive() -> None:
    report = _report(probes=[], probe_errors=3)
    assert report["verdict"] == "inconclusive"
    assert report["reasons"] == ["no_probe_samples"]
    probe = report["probe"]
    assert isinstance(probe, dict)
    assert probe["errors"] == 3
    assert probe["max_start_minus_after_s"] is None


def test_scan_failure_still_fails_without_probes() -> None:
    report = _report(probes=[], probe_errors=1, scan_starts=[6000])
    assert report["verdict"] == "fail"


def test_main_emits_redacted_json(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    root = _tree(tmp_path, {"4242": _stat(4242, SECRET_COMM, 10)})
    monkeypatch.setattr(checker, "PROC", root)
    monkeypatch.setattr(checker, "probe", lambda samples: ([Probe(1.0, 1.001, 99)] * samples, 0))
    monkeypatch.setattr(checker, "_tick_rate", lambda: 100)
    monkeypatch.setattr(checker, "_clocks", lambda: (2.0, 0.0))
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    assert checker.main(["--samples", "3"]) == 0
    text = out.getvalue()
    report = json.loads(text)
    assert report["schema"] == "brilliant-proc-start-clock/1"
    assert report["verdict"] == "pass"
    assert report["probe"]["samples"] == 3
    assert report["scan"]["processes"] == 1
    assert SECRET_COMM not in text
    assert "4242" not in text


@pytest.mark.parametrize("value", ["0", "201", "x"])
def test_main_rejects_out_of_range_samples(value: str) -> None:
    with pytest.raises(SystemExit) as error:
        checker.main(["--samples", value])
    assert error.value.code == 2


def test_main_exit_codes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(checker, "PROC", tmp_path)
    monkeypatch.setattr(checker, "_clocks", lambda: (2.0, 0.0))
    monkeypatch.setattr(checker, "_tick_rate", lambda: 100)
    monkeypatch.setattr(sys, "stdout", io.StringIO())
    monkeypatch.setattr(checker, "probe", lambda samples: ([Probe(1.0, 1.001, 900)], 0))
    assert checker.main([]) == 1
    monkeypatch.setattr(checker, "probe", lambda samples: ([], samples))
    assert checker.main([]) == 2


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="needs Linux /proc")
def test_live_probe_keeps_the_watchdog_bound_safe() -> None:
    """On any Linux host the start tick bound never falls below monotonic start."""
    probes, errors = checker.probe(3)
    assert errors == 0
    assert len(probes) == 3
    hz = os.sysconf("SC_CLK_TCK")
    for sample in probes:
        assert sample.before_s <= sample.after_s
        assert (sample.ticks + 1) / hz >= sample.before_s
