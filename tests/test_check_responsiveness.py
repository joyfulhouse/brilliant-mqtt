"""Synthetic display traces, not panel measurements."""

from __future__ import annotations

import io
import json
from typing import Any

import pytest

from tools.check_responsiveness import compare, main


@pytest.fixture
def trace() -> dict[str, Any]:
    return {
        "kind": "step",
        "limit_ms": 3000,
        "max_gap_ms": 1000,
        "network": "clear",
        "peers": "clear",
        "wired": {
            "requests": [[500, "ON", 0]],
            "primary": [[0, "OFF", None]] + [[ms, "ON", 0] for ms in range(1000, 11001, 1000)],
        },
        "mesh": {
            "requests": [[900, "ON", 0]],
            "accepted_ms": 7000,
            "primary": [[0, "OFF", None]]
            + [[ms, None, 0] for ms in range(1000, 87000, 1000)]
            + [[ms, "ON", 0] for ms in range(87000, 97001, 1000)],
            "independent": [[0, "OFF", None]] + [[ms, "ON", 0] for ms in range(1000, 11001, 1000)],
        },
    }


def test_separate_clocks_and_observers(trace: dict[str, Any]) -> None:
    report: dict[str, Any] = compare(trace)
    assert "peer_window" not in report
    assert report["wired_primary"]["first_match_ms"] == 500
    assert report["mesh_independent"]["first_match_ms"] == 100
    assert report["mesh_primary"]["first_match_ms"] == 86100
    assert report["mesh_primary"]["within_limit"] is False
    assert report["mesh_primary"]["stable_10s"] is True
    assert report["mesh_hold_covered"] is True


@pytest.fixture
def window(trace: dict[str, Any]) -> dict[str, Any]:
    trace["peer_window"] = {
        "owner": 1,
        "session": 2,
        "uncertainty_ms": 10,
        "coverage_ms": [0, 98000],
        "events": [],
    }
    return trace


def test_owner_failure_confounds_without_erasing_miss(window: dict[str, Any]) -> None:
    window["peer_window"]["events"] = [
        [1000, 2, 3, "forward_failed", None],
        [1100, 2, 3, "forward_failed", None],
        [1200, 2, 1, "forward_failed", None],
    ]
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["forward_failure_offsets_ms"] == [300]
    assert report["peer_window"]["declared"] == "clear"
    assert report["peers"] == "fault"
    assert report["confounded"] is True
    assert report["network"] == "clear"
    assert report["mesh_primary"]["within_limit"] is False
    assert report["mesh_independent"]["within_limit"] is True


def test_churn_pairs_only_matching_connections(window: dict[str, Any]) -> None:
    window["peer_window"]["events"] = [
        [1000, 2, 1, "connected", 1],
        [1100, 2, 1, "connected", 2],
        [1120, 2, 3, "disconnected", 1],
        [1130, 2, 1, "disconnected", 1],
        [1200, 2, 1, "disconnected", 3],
        [1230, 2, 1, "disconnected", 2],
    ]
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["link_lifetimes_ms"] == [130, 130]
    assert report["peer_window"]["disconnects"] == 3
    assert report["peer_window"]["connects"] == 2
    assert report["peer_window"]["forward_failure_offsets_ms"] == []
    assert report["peers"] == "unknown"
    assert report["confounded"] is None


@pytest.mark.parametrize("reconnected", [False, True])
def test_no_open_link_at_start(window: dict[str, Any], reconnected: bool) -> None:
    events = [[100, 2, 1, "connected", 1], [500, 2, 1, "disconnected", 1]]
    if reconnected:
        events.append([5000, 2, 1, "connected", 2])
    window["peer_window"]["events"] = events
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["unresolved_disconnect_at_start"] is True
    assert report["peers"] == "unknown"
    assert report["confounded"] is None


def test_link_restored_before_write_is_not_in_window_churn(window: dict[str, Any]) -> None:
    window["peer_window"]["events"] = [
        [200, 2, 1, "disconnected", 1],
        [500, 2, 1, "connected", 2],
    ]
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["unresolved_disconnect_at_start"] is False
    assert report["peers"] == "clear"


def test_connection_during_write_is_not_continuity(window: dict[str, Any]) -> None:
    window["peer_window"]["events"] = [[1000, 2, 1, "connected", 1]]
    assert compare(window)["peers"] == "unknown"


@pytest.mark.parametrize("stamp", [100, 890, 1200, 97010, 98000])
def test_no_cross_session_join(window: dict[str, Any], stamp: int) -> None:
    window["peer_window"]["events"] = [[stamp, 3, 1, "forward_failed", None]]
    with pytest.raises(ValueError, match="session"):
        compare(window)


@pytest.mark.parametrize(
    ("stamp", "status"),
    [
        (889, "clear"),
        (890, "unknown"),
        (910, "fault"),
        (96990, "fault"),
        (97010, "unknown"),
        (97011, "clear"),
    ],
)
def test_clock_uncertainty_at_both_edges(window: dict[str, Any], stamp: int, status: str) -> None:
    window["peer_window"]["events"] = [[stamp, 2, 1, "forward_failed", None]]
    report: dict[str, Any] = compare(window)
    assert report["peers"] == status
    assert report["peer_window"]["boundary_events"] == int(status == "unknown")


def test_first_request_to_last_observer_not_just_final_write(window: dict[str, Any]) -> None:
    window.update(kind="partial", limit_ms=1500)
    for path in ("wired", "mesh"):
        window[path]["requests"] = [[100, None, 0], [500, "ON", None]]
    window["mesh"]["primary"] = window["mesh"]["primary"][:9]
    window["peer_window"]["events"] = [
        [200, 2, 1, "forward_failed", None],
        [10990, 2, 1, "forward_failed", None],
    ]
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["forward_failure_offsets_ms"] == [-300, 10490]


@pytest.mark.parametrize("bounds", [None, [891, 98000], [0, 97009]])
def test_partial_or_missing_capture_cannot_clear_health(
    window: dict[str, Any], bounds: list[int] | None
) -> None:
    window["peer_window"]["coverage_ms"] = bounds
    report: dict[str, Any] = compare(window)
    assert report["peer_window"]["coverage_complete"] is False
    assert report["peers"] == "unknown"
    window["peers"] = "fault"
    assert compare(window)["peers"] == "fault"


def test_absence_is_not_peer_health_or_network_recovery(window: dict[str, Any]) -> None:
    window.update(network="fault", peers="unknown")
    report = compare(window)
    assert report["peers"] == "unknown"
    assert report["network"] == "fault"
    assert report["confounded"] is True


@pytest.mark.parametrize(
    "events",
    [
        [[900, True, 1, "connected", 1]],
        [[900, 2, 1, "mqtt_timeout", None]],
        [[900, 2, 1, "connected", None]],
        [[900, 2, 1, "forward_failed", 1]],
        [[98001, 2, 1, "forward_failed", None]],
        [[900, 2, 1, "forward_failed", None]] * 2,
        [[900, 2, 1, "connected", 1], [901, 2, 1, "connected", 1]],
        [[900, 2, 1, "disconnected", 1], [901, 2, 1, "connected", 1]],
        [[900, 2, 1, "connected", 1], [899, 2, 1, "disconnected", 1]],
    ],
)
def test_reject_ambiguous_peer_rows(window: dict[str, Any], events: list[object]) -> None:
    window["peer_window"]["events"] = events
    with pytest.raises(ValueError):
        compare(window)


@pytest.mark.parametrize("path", ["wired", "mesh", "independent"])
@pytest.mark.parametrize("kind", ["step", "partial", "burst"])
def test_brightness_change_requires_known_difference_at_start(
    trace: dict[str, Any], path: str, kind: str
) -> None:
    trace["kind"] = kind
    for load in (trace["wired"], trace["mesh"]):
        final_ms = load["requests"][-1][0]
        if kind == "partial":
            load["requests"] = [[100, None, 0], [final_ms, "ON", None]]
        if kind == "burst":
            trace["limit_ms"] = 5000
            load["requests"] = [[final_ms - level, "ON", level] for level in range(9, -1, -1)]
    rows = trace["mesh"]["independent"] if path == "independent" else trace[path]["primary"]
    rows[0] = [0, "ON", None]
    with pytest.raises(ValueError, match="starting brightness"):
        compare(trace)
    rows[0] = [0, "ON", 1]
    assert compare(trace)["mesh_hold_covered"] is True
    final_request = trace["wired" if path == "wired" else "mesh"]["requests"][-1][0]
    for state in ("ON", None):
        rows.insert(1, [final_request - 1, state, None])
        with pytest.raises(ValueError, match="unknown"):
            compare(trace)
        rows.pop(1)


def test_late_acceptance_requires_full_new_window(trace: dict[str, Any]) -> None:
    trace["mesh"]["primary"] = trace["mesh"]["primary"][:87]
    trace["mesh"]["independent"] = None
    trace["peers"] = "fault"
    report: dict[str, Any] = compare(trace)
    assert report["peers"] == "fault"
    assert report["confounded"] is True
    assert report["mesh_independent"] is None
    assert report["mesh_hold_covered"] is False
    assert report["mesh_primary"]["first_match_ms"] is None
    assert report["mesh_primary"]["within_limit"] is False


def test_unobserved_is_not_failure_or_success(trace: dict[str, Any]) -> None:
    trace["mesh"]["accepted_ms"] = None
    trace["mesh"]["primary"] = trace["mesh"]["primary"][:3]
    trace["wired"]["primary"].pop()
    report: dict[str, Any] = compare(trace)
    assert report["mesh_hold_covered"] is None
    assert report["mesh_primary"]["within_limit"] is None
    assert report["wired_primary"]["stable_10s"] is None


def test_uncertain_boundary_does_not_establish_stability(trace: dict[str, Any]) -> None:
    trace["network"] = "unknown"
    trace["wired"]["primary"][-1:] = [[10500, "ON", 0], [11001, "OFF", None]]
    report: dict[str, Any] = compare(trace)
    assert report["confounded"] is None
    assert report["wired_primary"]["stable_10s"] is None


def test_burst_scored_from_last_request_inclusive(trace: dict[str, Any]) -> None:
    trace.update(kind="burst", limit_ms=5000)
    for path in ("wired", "mesh"):
        trace[path]["requests"] = [[index * 90, "ON", 10 - index] for index in range(1, 11)]
    trace["wired"]["primary"] = (
        [[0, "OFF", None]]
        + [[ms, "ON", 1] for ms in range(1000, 5001, 1000)]
        + [[5900, "ON", 0], [6500, "ON", 1]]
    )
    report: dict[str, Any] = compare(trace)
    assert report["wired_primary"]["first_match_ms"] == 5000
    assert report["wired_primary"]["within_limit"] is True
    assert report["wired_primary"]["stable_10s"] is False


def test_partial_preserves_brightness_and_rejects_reversion(trace: dict[str, Any]) -> None:
    trace.update(kind="partial", limit_ms=1500)
    for path in ("wired", "mesh"):
        trace[path]["requests"].insert(0, [100, None, 0])
        trace[path]["requests"][1][2] = None
    trace["wired"]["primary"][1][2] = 1
    trace["mesh"]["independent"][-1][1] = None
    report: dict[str, Any] = compare(trace)
    assert report["wired_primary"]["first_match_ms"] == 1500
    assert report["mesh_independent"]["stable_10s"] is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("accepted_ms", True),
        ("accepted_ms", 899),
        ("accepted_ms", 98000),
        ("requests", [[900, "ON", 1]]),
        ("primary", []),
        ("primary", [[0, "OFF", None]]),
        ("primary", [[0, "ON", 0], [1000, "ON", 0]]),
        ("primary", [[0, "OFF", None], [1000, "ON", False]]),
        ("primary", [[0, "OFF", None], [1000, "ON", 256]]),
        ("primary", [[0, "OFF", None], [1000, "ON", 0], [950, "OFF", None]]),
        ("primary", [[0, "OFF", None], [1001, "ON", 0]]),
        ("primary", [[0, "OFF", None], [900, "ON", 0], [1000, "ON", 0]]),
    ],
)
def test_invalid_evidence(trace: dict[str, Any], field: str, value: object) -> None:
    trace["mesh"]["accepted_ms"] = None
    trace["mesh"][field] = value
    with pytest.raises(ValueError):
        compare(trace)


@pytest.mark.parametrize(
    ("key", "value"),
    [("kind", "burst"), ("limit_ms", 80000), ("max_gap_ms", 0), ("network", "online")],
)
def test_cannot_relabel_step_or_waive_threshold(
    trace: dict[str, Any], key: str, value: object
) -> None:
    trace[key] = value
    with pytest.raises(ValueError):
        compare(trace)


def test_cli_off_ignores_brightness_but_requires_observed_power(
    trace: dict[str, Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for path in ("wired", "mesh"):
        trace[path]["requests"] = [[500, "OFF", None]]
        trace[path]["primary"] = [[0, "ON", 70], [1000, None, 0], [2000, "OFF", 70]]
    trace["mesh"].update(accepted_ms=600, independent=None)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(trace)))
    assert main() == 0
    report = json.loads(capsys.readouterr().out)
    assert report["wired_primary"]["first_match_ms"] == 1500
    assert report["mesh_primary"]["first_match_ms"] == 1500
    assert report["mesh_hold_covered"] is False


def test_cli_rejects_duplicate_or_extra_fields(
    trace: dict[str, Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    payload = json.dumps(trace)
    for extra in ('"limit_ms": 1', '"extra": "not-for-output"'):
        monkeypatch.setattr("sys.stdin", io.StringIO("{" + extra + "," + payload[1:]))
        assert main() == 2
        captured = capsys.readouterr()
        assert not captured.out
        assert "not-for-output" not in captured.err
