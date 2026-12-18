"""Synthetic sysfs trees and ``ip -j neigh`` output for the #173 checks.

These prove parsing, verdict and redaction logic only. They say nothing about
whether a particular panel driver maintains its multicast counter.
"""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path

import pytest

from tools import check_group_rx as checker
from tools.check_group_rx import Counters, compare_rx, measure, parse_proc_net_dev, summarize_neigh

MAC = "02:00:5e:10:20:30"
PANEL = "192.0.2.17"
CONTROL = "192.0.2.18"
OTHER = "198.51.100.9"
PROC_DEV = """Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs
    lo: 4206931   10462    0    0    0     0          0         0  4206931   10462    0
 wlan0: 466255730   94206    0    0    0     0          0       311 69288991   67009    0
garbage line
"""


def _iface(root: Path, name: str, *, state: str = "up", rx: int = 0, group: int = 0) -> None:
    directory = root / name
    (directory / "statistics").mkdir(parents=True)
    (directory / "operstate").write_text(state + "\n")
    (directory / "address").write_text(MAC + "\n")
    (directory / "statistics" / "rx_packets").write_text(f"{rx}\n")
    (directory / "statistics" / "multicast").write_text(f"{group}\n")


def _bump(root: Path, name: str, rx: int, group: int) -> None:
    statistics = root / name / "statistics"
    (statistics / "rx_packets").write_text(f"{rx}\n")
    (statistics / "multicast").write_text(f"{group}\n")


def test_parse_proc_net_dev_reads_rx_packets_and_multicast() -> None:
    assert parse_proc_net_dev(PROC_DEV) == {"lo": (10462, 0), "wlan0": (94206, 311)}


def test_measure_reports_received_group_frames(tmp_path: Path) -> None:
    _iface(tmp_path, "wlan0", rx=100, group=10)
    _iface(tmp_path, "eth0", state="down")
    _iface(tmp_path, "lo", rx=5, group=0)
    ticks = iter([10.0, 30.5])
    report = measure(
        None,
        20,
        1,
        sys_root=tmp_path,
        proc_dev=tmp_path / "missing",
        sleep=lambda _: _bump(tmp_path, "wlan0", 400, 25),
        clock=lambda: next(ticks),
    )
    assert report == {
        "schema": "brilliant-group-rx/1",
        "window_s": 20.5,
        "min_frames": 1,
        "interfaces": [
            {
                "interface": "wlan0",
                "source": "sysfs",
                "rx_packets_delta": 300,
                "group_rx_delta": 15,
                "result": "received",
            }
        ],
        "verdict": "pass",
    }


def test_unicast_only_reception_fails(tmp_path: Path) -> None:
    _iface(tmp_path, "wlan0", rx=100, group=10)
    report = measure(
        ["wlan0"],
        20,
        1,
        sys_root=tmp_path,
        sleep=lambda _: _bump(tmp_path, "wlan0", 400, 10),
    )
    assert report["verdict"] == "fail"
    rows = report["interfaces"]
    assert isinstance(rows, list)
    assert rows[0]["result"] == "none"


def test_below_min_frames_with_traffic_fails(tmp_path: Path) -> None:
    _iface(tmp_path, "wlan0", rx=0, group=0)
    report = measure(
        ["wlan0"], 5, 10, sys_root=tmp_path, sleep=lambda _: _bump(tmp_path, "wlan0", 50, 3)
    )
    assert report["verdict"] == "fail"
    rows = report["interfaces"]
    assert isinstance(rows, list)
    assert rows[0]["result"] == "below_minimum"


def test_counter_zero_since_boot_is_inconclusive(tmp_path: Path) -> None:
    # A driver that never maintains the multicast counter must not read as a fault.
    _iface(tmp_path, "eth0", rx=100, group=0)
    report = measure(
        ["eth0"], 5, 1, sys_root=tmp_path, sleep=lambda _: _bump(tmp_path, "eth0", 400, 0)
    )
    assert report["verdict"] == "inconclusive"
    rows = report["interfaces"]
    assert isinstance(rows, list)
    assert rows[0]["result"] == "counter_zero_since_boot"


def test_idle_interface_is_inconclusive_alone(tmp_path: Path) -> None:
    _iface(tmp_path, "wlan0", rx=7, group=1)
    report = measure(["wlan0"], 5, 1, sys_root=tmp_path, sleep=lambda _: None)
    assert report["verdict"] == "inconclusive"


def test_idle_interface_does_not_block_a_pass_elsewhere() -> None:
    before = {"wlan0": Counters(0, 0, "sysfs"), "eth0": Counters(9, 0, "sysfs")}
    after = {"wlan0": Counters(50, 5, "sysfs"), "eth0": Counters(9, 0, "sysfs")}
    report = compare_rx(before, after, window_s=5, min_frames=1)
    assert report["verdict"] == "pass"


@pytest.mark.parametrize(
    ("first", "last"),
    [
        (Counters(100, 10, "sysfs"), Counters(5, 1, "sysfs")),  # counter reset
        (None, Counters(5, 1, "sysfs")),  # unreadable at start
        (Counters(1, 1, "sysfs"), Counters(9, 9, "proc")),  # source changed
    ],
)
def test_unusable_counters_are_inconclusive(first: Counters | None, last: Counters) -> None:
    report = compare_rx({"wlan0": first}, {"wlan0": last}, window_s=5, min_frames=1)
    assert report["verdict"] == "inconclusive"


def test_proc_net_dev_fallback(tmp_path: Path) -> None:
    proc_dev = tmp_path / "dev"
    proc_dev.write_text(PROC_DEV)

    def advance(_: float) -> None:
        proc_dev.write_text(PROC_DEV.replace("94206", "94300").replace(" 311 ", " 320 "))

    report = measure(["wlan0"], 5, 1, sys_root=tmp_path / "none", proc_dev=proc_dev, sleep=advance)
    assert report["verdict"] == "pass"
    rows = report["interfaces"]
    assert isinstance(rows, list)
    assert rows[0]["source"] == "proc"
    assert rows[0]["group_rx_delta"] == 9


def test_unusual_interface_names_are_aliased() -> None:
    counters = {"vlan.4031": Counters(0, 0, "sysfs")}
    report = compare_rx(counters, counters, window_s=1, min_frames=1)
    rows = report["interfaces"]
    assert isinstance(rows, list)
    assert rows[0]["interface"] == "if1"


def _neigh() -> list[dict[str, object]]:
    return [
        {"dst": PANEL, "dev": "vlan30", "lladdr": MAC, "state": ["REACHABLE"]},
        {"dst": CONTROL, "dev": "vlan30", "state": ["INCOMPLETE"]},
        {"dst": OTHER, "dev": "eth0", "lladdr": MAC, "state": ["STALE"]},
        {"dst": "fe80::1", "dev": "eth0", "lladdr": MAC, "router": None, "state": ["STALE"]},
    ]


def test_neigh_targets_are_aliased_and_judged() -> None:
    report = summarize_neigh(_neigh(), [PANEL, CONTROL])
    assert report["targets"] == [
        {"target": "target1", "states": ["REACHABLE"], "result": "usable"},
        {"target": "target2", "states": ["INCOMPLETE"], "result": "unresolved"},
    ]
    assert report["verdict"] == "fail"
    assert report["states"] == {"INCOMPLETE": 1, "REACHABLE": 1, "STALE": 2}


def test_neigh_all_usable_targets_pass() -> None:
    assert summarize_neigh(_neigh(), [PANEL, OTHER])["verdict"] == "pass"


def test_neigh_missing_target_is_inconclusive() -> None:
    report = summarize_neigh(_neigh(), [PANEL, "192.0.2.99"])
    assert report["verdict"] == "inconclusive"


def test_neigh_without_targets_is_a_summary_only(monkeypatch: pytest.MonkeyPatch) -> None:
    report = summarize_neigh(_neigh(), dev="vlan30")
    assert report["verdict"] is None
    assert report["unresolved_entries"] == 1
    assert summarize_neigh(_neigh(), dev="eth0")["entries"] == 2
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(_neigh())))
    monkeypatch.setattr(sys, "stdout", io.StringIO())
    assert checker.main(["neigh"]) == 0


def test_neigh_normalises_addresses() -> None:
    data = [{"dst": "2001:db8::0:1", "dev": "eth0", "state": "FAILED"}]
    report = summarize_neigh(data, ["2001:DB8::1"])
    assert report["verdict"] == "fail"


@pytest.mark.parametrize("data", [{}, ["x"], [1]])
def test_neigh_rejects_unexpected_json(data: object) -> None:
    with pytest.raises(ValueError):
        summarize_neigh(data)


def test_main_neigh_from_stdin_is_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(_neigh())))
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    assert checker.main(["neigh", "--target", PANEL]) == 0
    text = out.getvalue()
    for secret in (PANEL, CONTROL, OTHER, MAC, "fe80"):
        assert secret not in text
    assert json.loads(text)["targets"][0]["target"] == "target1"


def test_main_neigh_from_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "neigh.json"
    path.write_text(json.dumps(_neigh()))
    monkeypatch.setattr(sys, "stdout", io.StringIO())
    assert checker.main(["neigh", "--file", str(path), "--target", CONTROL]) == 1


def test_main_invalid_neigh_json_never_echoes_input(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "stdin", io.StringIO(f'[{{"dst": "{PANEL}"'))
    assert checker.main(["neigh"]) == 2
    captured = capsys.readouterr()
    assert PANEL not in captured.err
    assert captured.out == ""


def test_main_rx_never_reads_addresses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _iface(tmp_path, "wlan0", rx=1, group=1)
    monkeypatch.setattr(checker, "SYS_NET", tmp_path)

    def fake(names: list[str] | None, window: int, minimum: int) -> dict[str, object]:
        def advance(_: float) -> None:
            _bump(tmp_path, "wlan0", 9, 4)

        return measure(names, window, minimum, sys_root=tmp_path, sleep=advance)

    monkeypatch.setattr(checker, "measure", fake)
    assert checker.main(["rx", "--iface", "wlan0", "--window", "1"]) == 0
    assert MAC not in capsys.readouterr().out


@pytest.mark.parametrize("window", ["0", "601", "x"])
def test_main_rejects_out_of_range_window(window: str) -> None:
    with pytest.raises(SystemExit) as error:
        checker.main(["rx", "--window", window])
    assert error.value.code == 2
