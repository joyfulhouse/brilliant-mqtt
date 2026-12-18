"""Synthetic slider event captures (#246), not panel measurements."""

from __future__ import annotations

import io
import json
from typing import Any

import pytest

from tools import capture_slider_events as cap
from tools.capture_slider_events import BrokerSettings, Message, main

PANEL = "kitchen-panel-7"
EVENT = f"brilliant/{PANEL}/virtual_slider/fan/event"
STATE = f"brilliant/{PANEL}/virtual_slider_fan/state"
META = f"brilliant/{PANEL}/bridge"
BASE = 1_797_600_000.0


def _state(mode: str) -> str:
    return json.dumps({"mode": mode, "state": "ON", "brightness": 128, "event_seq": 11})


def _event(event_type: str, seq: int, **extra: int) -> str:
    return json.dumps({"event_type": event_type, "seq": seq, "brightness": 128, **extra})


def _meta() -> str:
    return json.dumps(
        {
            "agent_version": "0.18.1",
            "panel_firmware": "26.10.21",
            "deployment_id": "secret-deployment-uuid",
            "diag": {"host": "10.0.0.5"},
        }
    )


def _dump(*rows: tuple[float, str, str]) -> str:
    return "".join(f"{BASE + t:.9f} {topic} {payload}\n" for t, topic, payload in rows)


def _gesture_dump(*taps: tuple[float, str, int]) -> str:
    rows = [
        (0.0, META, _meta()),
        (0.0, STATE, _state("gesture_50")),
        (0.812, EVENT, _event("swipe_up", 12, step_delta=1, raw_intensity=500)),
    ]
    rows += [(t, EVENT, _event(kind, seq)) for t, kind, seq in taps]
    return _dump(*rows)


def _run(text: str, *argv: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = main(["--from-file", "-", *argv], env={}, stdin=io.StringIO(text), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def _redacted(text: str) -> None:
    for secret in (PANEL, "fan", "secret-deployment-uuid", "10.0.0.5", "broker.example", "hunter2"):
        assert secret not in text


def test_settled_swipe_then_double_tap_is_yes_and_redacted() -> None:
    code, out, err = _run(_gesture_dump((2.010, "double_tap", 13)), "--expect", "double")
    assert code == cap.EXIT_YES, out
    assert "agent_version: 0.18.1" in out and "panel_firmware: 26.10.21" in out
    assert "mode=gesture_50 settle_window_s=0.40 (agent default" in out
    assert "tap_window_s=0.45 (agent default, not read from the panel)" in out
    lines = [line for line in out.splitlines() if " ms " in line]
    assert lines == [
        "  +     0 ms  swipe_up          step_delta=1 brightness=128 raw_intensity=500 seq=12",
        "  +  1198 ms  double_tap        brightness=128 seq=13",
    ]
    assert "no extra bottom tap: yes" in out
    assert out.count(": yes") >= 4
    _redacted(out + err)


def test_extra_bottom_single_tap_after_swipe_is_no() -> None:
    code, out, _ = _run(_gesture_dump((1.105, "single_tap", 13), (2.4, "double_tap", 14)))
    assert code == cap.EXIT_NO
    assert "no extra bottom tap: no (extra: single_tap)" in out
    assert "no extra bottom tap: no" in out


def test_wrong_multi_tap_or_none_is_no() -> None:
    code, out, _ = _run(_gesture_dump((2.0, "triple_tap", 13)), "--expect", "double")
    assert code == cap.EXIT_NO and "intended multi-tap: no (got triple_tap)" in out
    code, out, _ = _run(_gesture_dump())
    assert code == cap.EXIT_NO and "intended multi-tap: no (0 multi-tap event(s))" in out


def test_unsettled_stepped_swipe_is_no() -> None:
    text = _dump(
        (0.0, STATE, _state("stepped")),
        (0.5, EVENT, _event("step_2", 3, previous_step=1, step_delta=1)),
        (0.7, EVENT, _event("step_3", 4, previous_step=2, step_delta=1)),
        (1.9, EVENT, _event("triple_tap", 5)),
    )
    code, out, _ = _run(text, "--tap-window", "0.6", "--settle-window", "0.25")
    assert code == cap.EXIT_NO
    assert "single settled swipe: no (2 movement event(s))" in out
    assert "settle_window_s=0.25 (given) tap_window_s=0.60 (given)" in out
    assert "agent_version: unknown" in out


def test_immediate_dimmer_movements_are_expected() -> None:
    text = _dump(
        (0.0, STATE, _state("virtual")),
        (0.1, EVENT, _event("brightness_change", 7)),
        (0.2, EVENT, _event("step_3", 8)),
        (0.3, EVENT, _event("swipe_up", 9)),
        (1.4, EVENT, _event("triple_tap", 10)),
    )
    code, out, _ = _run(text, "--expect", "triple", "--agent-version", "0.18.2")
    assert code == cap.EXIT_YES, out
    assert "mode=virtual_dimmer settle_window_s=0.00" in out
    assert "settle window 0: all 3 movement event(s) publish immediately" in out
    assert "agent_version: 0.18.2" in out


def test_seq_gap_or_mode_change_is_inconclusive() -> None:
    code, out, _ = _run(_gesture_dump((2.0, "double_tap", 15)))
    assert code == cap.EXIT_INCONCLUSIVE
    assert "complete capture: inconclusive (2 missing event(s))" in out
    text = _gesture_dump((2.0, "double_tap", 13)) + _dump((3.0, STATE, _state("stepped")))
    code, out, _ = _run(text)
    assert code == cap.EXIT_INCONCLUSIVE and "mode: inconclusive (mode changed" in out


def test_events_before_the_swipe_are_listed_not_judged() -> None:
    text = _dump(
        (0.0, STATE, _state("gesture_50")),
        (0.1, EVENT, _event("single_tap", 11)),
        (1.5, EVENT, _event("swipe_down", 12, step_delta=2)),
        (2.6, EVENT, _event("double_tap", 13)),
    )
    code, out, _ = _run(text)
    assert code == cap.EXIT_YES, out
    assert "single_tap        brightness=128 seq=11  (before the swipe; not evaluated)" in out


def test_unknown_mode_needs_a_hint() -> None:
    text = _dump(
        (0.0, EVENT, _event("swipe_up", 1)),
        (1.0, EVENT, _event("double_tap", 2)),
    )
    code, out, _ = _run(text)
    assert code == cap.EXIT_INCONCLUSIVE and "mode unknown; pass --mode" in out
    code, out, _ = _run(text, "--mode", "gesture_50")
    assert code == cap.EXIT_YES


def test_malformed_and_foreign_messages() -> None:
    text = _gesture_dump((2.0, "double_tap", 13)) + _dump(
        (2.5, EVENT, "not json"),
        (2.6, f"brilliant/{PANEL}/light_1/state", _state("stepped")),
        (2.7, EVENT, json.dumps({"event_type": "rm -rf", "seq": 14})),
    )
    code, out, _ = _run(text)
    assert code == cap.EXIT_INCONCLUSIVE
    assert "complete capture: inconclusive (2 malformed event(s))" in out
    assert "rm -rf" not in out and "mode=gesture_50" in out


def test_multi_panel_dump_requires_panel() -> None:
    other = _dump((0.5, "brilliant/den/virtual_slider/lamp/event", _event("swipe_up", 1)))
    text = _gesture_dump((2.0, "double_tap", 13)) + other
    code, _, err = _run(text)
    assert code == cap.EXIT_ERROR and "covers 2 panels; choose one with --panel" in err
    code, out, _ = _run(text, "--panel", PANEL)
    assert code == cap.EXIT_YES and out.count("\nslider ") == 1


def test_untimestamped_dump_is_rejected() -> None:
    code, _, err = _run(f"{EVENT} {_event('swipe_up', 1)}\n")
    assert code == cap.EXIT_ERROR and "mosquitto_sub -F '%U %t %p'" in err


def test_no_events() -> None:
    code, out, _ = _run(_dump((0.0, META, _meta())))
    assert code == cap.EXIT_INCONCLUSIVE and "no slider Action events captured" in out


def _history_row(entity: str, state: str, when: str, **attributes: Any) -> dict[str, Any]:
    return {"entity_id": entity, "state": state, "attributes": attributes, "last_changed": when}


def _fired(entity: str, fired: str, event_type: str, seq: int, lag: str = ".001") -> Any:
    # A real fire is recorded milliseconds after the time in its state.
    changed = fired[:19] + lag + "+00:00"
    return _history_row(entity, fired, changed, event_type=event_type, seq=seq)


def test_home_assistant_history_export() -> None:
    action = "event.fan_slider_action"
    history = [
        [
            _fired(action, "2026-12-18T10:00:00.100+00:00", "double_tap", 10, ".102"),
            _fired(action, "2026-12-18T10:00:05.250+00:00", "swipe_up", 11, ".251"),
            _fired(action, "2026-12-18T10:00:06.750+00:00", "triple_tap", 12, ".754"),
            _history_row(action, "unavailable", "2026-12-18T10:00:09.000+00:00"),
        ],
        [_history_row("select.fan_slider_mode", "gesture_50", "2026-12-18T09:00:00+00:00")],
    ]
    code, out, _ = _run(json.dumps(history), "--expect", "triple")
    assert code == cap.EXIT_YES, out
    assert "source: Home Assistant history export" in out
    assert "+  6650 ms  triple_tap" in out and "fan_slider" not in out
    assert "(before the swipe; not evaluated)" in out
    assert "window start" not in out


def test_history_window_start_row_is_not_a_captured_event() -> None:
    # /api/history/period restates each entity's state at the window start,
    # stamped with the start time: for an event entity, an earlier fire.
    action = "event.fan_slider_action"
    start = "2026-12-18T10:00:00.000+00:00"
    history = [
        [
            _history_row(
                action, "2026-12-18T09:40:00.500+00:00", start, event_type="step_2", seq=40
            ),
            _fired(action, "2026-12-18T10:00:05.250+00:00", "step_3", 41, ".252"),
            _fired(action, "2026-12-18T10:00:06.750+00:00", "double_tap", 42, ".753"),
        ],
        [_history_row("select.fan_slider_mode", "stepped", start)],
    ]
    code, out, _ = _run(json.dumps(history), "--expect", "double")
    assert code == cap.EXIT_YES, out
    assert "step_2" not in out and "seq=40" not in out
    assert "1 window-start row(s) restating an earlier event were skipped" in out
    assert "single settled swipe: yes (1 movement event(s))" in out


def test_bad_arguments() -> None:
    assert main(["--password", "hunter2"], env={}, err=io.StringIO()) == cap.EXIT_ERROR
    err = io.StringIO()
    assert main([], env={}, err=err) == cap.EXIT_ERROR and "pass --panel" in err.getvalue()
    for argv in (
        ["--panel", "brilliant/#"],
        ["--panel", PANEL, "--seconds", "601"],
        ["--panel", PANEL, "--seconds", "0"],
        ["--from-file", "-", "--tap-window", "-1"],
    ):
        assert main(argv, env={"MQTT_HOST": "h"}, stdin=io.StringIO(""), err=io.StringIO()) == 2


def _live(record: list[tuple[str, float, BrokerSettings]], messages: list[Message]) -> Any:
    def live(panel: str, seconds: float, settings: BrokerSettings) -> list[Message]:
        record.append((panel, seconds, settings))
        return messages

    return live


def test_live_capture_reads_credentials_from_env_only() -> None:
    record: list[tuple[str, float, BrokerSettings]] = []
    rows = [
        Message(BASE, META, _meta()),
        Message(BASE, STATE, _state("gesture_50")),
        Message(BASE + 1.0, EVENT, _event("swipe_up", 1)),
        Message(BASE + 2.5, EVENT, _event("double_tap", 2)),
    ]
    env = {
        "MQTT_HOST": "broker.example",
        "MQTT_PORT": "8883",
        "MQTT_USERNAME": "reporter",
        "MQTT_PASSWORD": "hunter2",
        "MQTT_TLS_ENABLED": "1",
    }
    out, err = io.StringIO(), io.StringIO()
    code = main(
        ["--panel", PANEL, "--seconds", "45"], env=env, out=out, err=err, live=_live(record, rows)
    )
    assert code == cap.EXIT_YES, out.getvalue()
    assert record == [
        (PANEL, 45.0, BrokerSettings("broker.example", 8883, "reporter", "hunter2", True, None))
    ]
    assert "live MQTT subscribe, 45 s window" in out.getvalue()
    _redacted(out.getvalue() + err.getvalue())


def test_live_capture_prompts_instead_of_taking_a_password_argument() -> None:
    record: list[tuple[str, float, BrokerSettings]] = []
    asked: list[str] = []

    def prompt(text: str) -> str:
        asked.append(text)
        return "hunter2"

    env = {"MQTT_HOST": "broker.example", "MQTT_USERNAME": "reporter"}
    out = io.StringIO()
    code = main(
        ["--panel", PANEL],
        env=env,
        out=out,
        err=io.StringIO(),
        live=_live(record, []),
        prompt=prompt,
    )
    assert code == cap.EXIT_INCONCLUSIVE and "may read brilliant/<panel>/#" in out.getvalue()
    assert asked == ["MQTT password (not stored): "] and record[0][2].password == "hunter2"
    err = io.StringIO()
    assert main(["--panel", PANEL], env=env, err=err, live=_live([], [])) == cap.EXIT_ERROR
    assert "MQTT_PASSWORD" in err.getvalue() and "hunter2" not in err.getvalue()


class _Reason:
    def __init__(self, failure: bool) -> None:
        self.is_failure = failure

    def __str__(self) -> str:
        return "Not authorized" if self.is_failure else "Success"


class _PahoMessage:
    def __init__(self, topic: str, payload: str) -> None:
        self.topic = topic
        self.payload = payload.encode()


class FakePaho:
    instances: list[FakePaho] = []
    refuse = False

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.calls: list[tuple[str, Any]] = []
        self.on_connect: Any = None
        self.on_message: Any = None
        FakePaho.instances.append(self)

    def username_pw_set(self, username: str, password: str | None) -> None:
        self.calls.append(("auth", username))

    def tls_set(self, ca_certs: str | None = None) -> None:
        if ca_certs == "/missing.pem":
            raise FileNotFoundError(2, "No such file or directory", ca_certs)
        self.calls.append(("tls", ca_certs))

    def connect(self, host: str, port: int, keepalive: int) -> None:
        self.calls.append(("connect", (host, port, keepalive)))

    def subscribe(self, topic: str, qos: int) -> None:
        self.calls.append(("subscribe", topic))

    def publish(self, *args: Any, **kwargs: Any) -> None:
        raise AssertionError("the capture tool must never publish")

    def loop_start(self) -> None:
        self.on_connect(self, None, None, _Reason(FakePaho.refuse), None)
        for topic, payload in (
            (EVENT, _event("swipe_up", 1)),
            (f"brilliant/{PANEL}/light_1/state", "{}"),
            (STATE, _state("stepped")),
        ):
            self.on_message(self, None, _PahoMessage(topic, payload))

    def loop_stop(self) -> None:
        self.calls.append(("loop_stop", None))

    def disconnect(self) -> None:
        self.calls.append(("disconnect", None))


@pytest.fixture
def paho(monkeypatch: pytest.MonkeyPatch) -> type[FakePaho]:
    import paho.mqtt.client as mqtt

    FakePaho.instances = []
    FakePaho.refuse = False
    monkeypatch.setattr(mqtt, "Client", FakePaho)
    return FakePaho


def test_paho_session_only_subscribes(paho: type[FakePaho]) -> None:
    settings = BrokerSettings("broker.example", 8883, "reporter", "hunter2", True, "/ca.pem")
    slept: list[float] = []
    ticks = iter([5.0, 6.0])
    messages = cap.capture_live(PANEL, 30, settings, sleep=slept.append, clock=lambda: next(ticks))
    client = paho.instances[0]
    assert client.kwargs["clean_session"] is True
    assert str(client.kwargs["client_id"]).startswith("brilliant-capture-")
    assert client.calls == [
        ("auth", "reporter"),
        ("tls", "/ca.pem"),
        ("connect", ("broker.example", 8883, 30)),
        ("subscribe", f"brilliant/{PANEL}/virtual_slider/+/event"),
        ("subscribe", f"brilliant/{PANEL}/+/state"),
        ("subscribe", f"brilliant/{PANEL}/bridge"),
        ("disconnect", None),
        ("loop_stop", None),
    ]
    assert slept == [30]
    assert [(m.t, m.topic) for m in messages] == [(5.0, EVENT), (6.0, STATE)]


def test_paho_refusal_is_reported_without_details(paho: type[FakePaho]) -> None:
    paho.refuse = True
    settings = BrokerSettings("broker.example", 1883, None, None, False, None)
    with pytest.raises(cap.CaptureError, match=r"refused the connection \(Not authorized\)"):
        cap.capture_live(PANEL, 30, settings, sleep=lambda _: None)
    assert ("auth", "reporter") not in paho.instances[0].calls
    assert paho.instances[0].calls[-1] == ("loop_stop", None)


def test_unreadable_ca_file_is_a_capture_error(paho: type[FakePaho]) -> None:
    settings = BrokerSettings("broker.example", 8883, None, None, True, "/missing.pem")
    with pytest.raises(cap.CaptureError, match=r"cannot set up TLS \(FileNotFoundError\)"):
        cap.capture_live(PANEL, 30, settings, sleep=lambda _: None)
