"""Offline replay with invented times and independently observed stages."""

from io import BytesIO
from pathlib import Path

import pytest

from tools import diyhue_reflection as timing


def test_separate_stages_and_bursts() -> None:
    fixture = Path(__file__).parent / "fixtures/diyhue_reflection.csv"
    with fixture.open("rb") as stream:
        report = timing.analyze(stream, timing.STAGES, end_ms=2000, timeout_ms=1000)
    assert report.events == 4
    assert report.lights == 2
    assert report.read_intervals_ms.median == 500
    assert report.display_regressions == 1
    assert report.stages["arrival"].delay_ms.median == 15
    assert report.stages["cache"].delay_ms.median == 35
    api = report.stages["api"]
    assert api.delay_ms.median == 250
    assert (api.matches, api.superseded, api.timeouts, api.unresolved) == (2, 1, 0, 1)
    assert report.stages["read"].delay_ms.median == 400
    display = report.stages["display"]
    assert (display.matches, display.superseded, display.timeouts, display.unresolved) == (
        1,
        1,
        1,
        1,
    )
    assert display.delay_ms.median == 425
    assert report.stages["settled"].delay_ms.median == 700


def test_samples_include_failures_but_exclude_stage_specific_supersessions() -> None:
    rows = b"0,1,ha,1\n1,1,cache,1\n2,1,ha,3\n3,1,api,1\n4,1,api,3\n14,1,ha,4\n"
    report = timing.analyze(BytesIO(rows), ("cache", "api"), end_ms=15, timeout_ms=10)
    assert report.events == 3
    assert report.stages["cache"].samples == 3
    assert report.stages["api"].samples == 2
    for stage in report.stages.values():
        assert stage.samples == stage.matches + stage.timeouts + stage.unresolved
        assert stage.samples == report.events - stage.superseded


def test_no_ha_changes_give_no_latency_samples() -> None:
    report = timing.analyze(BytesIO(b"0,1,api,0\n"), ("api",), end_ms=20, timeout_ms=10)
    assert report.events == report.stages["api"].samples == 0
    assert report.stages["api"].delay_ms.median is None


@pytest.mark.parametrize("prior", [b"", b"0,2,ha,2\n", b"0,1,ha,1\n"])
def test_display_must_reference_a_recorded_change_on_that_light(prior: bytes) -> None:
    rows = prior + b"1,1,ha,3\n2,1,display,3\n3,1,settled,3\n4,1,display,2\n"
    with pytest.raises(ValueError, match="unknown change"):
        timing.analyze(BytesIO(rows), ("display", "settled"), end_ms=5, timeout_ms=10)


def test_api_only_inclusive_deadline_first_match_and_late_response() -> None:
    stream = BytesIO(b"0,1,ha,1\n10,1,api,1\n11,1,ha,2\n22,1,api,2\n23,1,ha,3\n")
    report = timing.analyze(stream, ("api",), end_ms=24, timeout_ms=10)
    assert set(report.stages) == {"api"}
    assert report.read_intervals_ms.median is None
    api = report.stages["api"]
    assert (api.matches, api.superseded, api.timeouts, api.unresolved) == (1, 0, 1, 1)
    assert api.delay_ms.maximum == 10


def test_no_matches_and_incomplete_settling() -> None:
    stream = BytesIO(b"0,1,ha,1\n1,1,display,1\n2,1,settled,1\n3,1,display,0\n")
    report = timing.analyze(stream, ("display", "settled"), end_ms=5, timeout_ms=10)
    assert report.stages["settled"].unresolved == 1
    assert report.stages["settled"].delay_ms.p95 is None


def test_display_after_deadline_does_not_reopen_sample() -> None:
    stream = BytesIO(b"0,1,ha,1\n11,1,display,1\n12,1,settled,1\n")
    report = timing.analyze(stream, ("display", "settled"), end_ms=20, timeout_ms=10)
    assert report.stages["settled"].timeouts == 1
    assert report.stages["display"].timeouts == 1


def test_nearest_rank_and_first_match() -> None:
    rows = "".join(f"0,{i},ha,1\n" for i in range(1, 21))
    rows += "".join(f"{i},{i},api,1\n" for i in range(1, 21))
    rows += "21,1,api,1\n"
    api = timing.analyze(BytesIO(rows.encode()), ("api",), end_ms=22, timeout_ms=22).stages["api"]
    assert (api.delay_ms.median, api.delay_ms.p95, api.delay_ms.maximum) == (10.5, 19, 20)


@pytest.mark.parametrize(
    "rows",
    [
        b"1,1,ha,1\n0,1,api,1\n",
        b"0,1,ha,1\n1,1,ha,1\n",
        b"0,1,ha,1\n1,1,api,2\n",
        b"0,1,ha,1\n1,1,settled,1\n",
        b"0,1,ha,1\n20,1,api,1\n",
        b"0,1,ha,0\n",
        b"0,1,private,1\n",
        b"x" * 500,
    ],
)
def test_reject_invalid_input_without_echo(rows: bytes) -> None:
    with pytest.raises(ValueError) as exc:
        timing.analyze(BytesIO(rows), timing.STAGES, end_ms=10, timeout_ms=10)
    assert "private" not in str(exc.value)


def test_bound_trace(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(timing, "MAX_ROWS", 1)
    with pytest.raises(ValueError):
        timing.analyze(BytesIO(b"0,1,ha,1\n1,1,api,1\n"), ("api",), end_ms=10, timeout_ms=10)
