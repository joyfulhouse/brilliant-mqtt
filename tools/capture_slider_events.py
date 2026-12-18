"""Capture a virtual-slider Action event sequence for a redacted field report (#246).

Read-only. Live mode connects to the broker, only subscribes to the slider
event/state topics and the bridge meta topic of one panel for a bounded
window, then disconnects. It never publishes, retains or stores anything, and
reads credentials only from the environment (or an interactive prompt).
File mode replays a timestamped ``mosquitto_sub -F '%U %t %p'`` dump or a Home
Assistant ``/api/history/period`` JSON export instead.

The report omits the panel name, broker address, slider IDs, deployment ID,
diagnostics and wall-clock time. It prints each slider's events with relative
millisecond offsets, the agent and firmware versions, the mode, the settle and
tap windows, and an offline evaluation of "a single settled swipe followed by
the intended multi-tap, with no extra bottom tap".

Usage::

    MQTT_HOST=broker.local MQTT_USERNAME=me \\
      uv run --frozen python -m tools.capture_slider_events --panel <panel> --seconds 60
    uv run --frozen python -m tools.capture_slider_events --from-file slider-dump.txt

Exit codes: 0 yes, 1 no, 2 usage/input/connection error, 3 inconclusive.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from itertools import pairwise
from typing import Any, TextIO

DEFAULT_TAP_WINDOW_S = 0.45
# Agent default for stepped/gesture_50; virtual_dimmer publishes immediately.
DEFAULT_SETTLE_S = 0.40
MAX_SECONDS = 600
CONNECT_TIMEOUT_S = 10.0
MAX_MESSAGES = 20_000
MAX_PAYLOAD = 4096
# A real event-entity fire is recorded milliseconds after its state time.
RESTATED_S = 1.0

EXIT_YES, EXIT_NO, EXIT_ERROR, EXIT_INCONCLUSIVE = 0, 1, 2, 3

TAP_COUNTS = {
    "single_tap": 1,
    "double_tap": 2,
    "triple_tap": 3,
    "quadruple_tap": 4,
    "quintuple_tap": 5,
}
EXPECT = {"double": 2, "triple": 3, "quadruple": 4, "quintuple": 5}
MODES = ("virtual_dimmer", "stepped", "gesture_50", "passthrough")
_MODE_ALIASES = {"virtual": "virtual_dimmer"}
_EVENT_FIELDS = ("step", "previous_step", "step_delta", "brightness", "raw_intensity", "seq")

_PANEL = re.compile(r"[A-Za-z0-9_-]{1,64}")
_EVENT_TYPE = re.compile(r"(?:[a-z]+_tap|swipe_up|swipe_down|brightness_change|step_[0-9]{1,3})")
_VERSION = re.compile(r"[0-9A-Za-z.+_-]{1,40}")
_EVENT_TOPIC = re.compile(r"brilliant/([^/]+)/virtual_slider/([^/]+)/event")
_STATE_TOPIC = re.compile(r"brilliant/([^/]+)/virtual_slider_([^/]+)/state")
_META_TOPIC = re.compile(r"brilliant/([^/]+)/bridge")


class CaptureError(Exception):
    """A usage, input or connection problem; the message is already redacted."""


@dataclass(frozen=True)
class Message:
    """One received message: seconds on an arbitrary clock, topic, payload."""

    t: float
    topic: str
    payload: str


@dataclass(frozen=True)
class Event:
    t: float
    event_type: str
    fields: dict[str, int]


@dataclass
class Slider:
    modes: list[str] = field(default_factory=list)
    events: list[Event] = field(default_factory=list)
    malformed: int = 0


@dataclass
class Capture:
    source: str
    agent_version: str | None = None
    panel_firmware: str | None = None
    sliders: dict[str, Slider] = field(default_factory=dict)
    window_start_rows: int = 0

    def slider(self, key: str) -> Slider:
        return self.sliders.setdefault(key, Slider())


# ---------------------------------------------------------------------------
# Typed parsing (shared by live and file modes)
# ---------------------------------------------------------------------------


def _object(payload: str) -> dict[str, Any] | None:
    if len(payload) > MAX_PAYLOAD:
        return None
    try:
        data = json.loads(payload)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def _version(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str) and _VERSION.fullmatch(value):
        return value
    return "<unrecognized>"


def _mode(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    mode = _MODE_ALIASES.get(value, value)
    return mode if mode in MODES else None


def _event(t: float, data: dict[str, Any]) -> Event | None:
    event_type = data.get("event_type")
    if not isinstance(event_type, str) or not _EVENT_TYPE.fullmatch(event_type):
        return None
    if event_type.endswith("_tap") and event_type not in TAP_COUNTS:
        return None
    fields = {
        name: data[name]
        for name in _EVENT_FIELDS
        if type(data.get(name)) is int  # bool and float are not slider fields
    }
    return Event(t, event_type, fields)


def _record_mode(slider: Slider, mode: str | None) -> None:
    if mode is not None and (not slider.modes or slider.modes[-1] != mode):
        slider.modes.append(mode)


def _panel_of(topic: str) -> str | None:
    for pattern in (_EVENT_TOPIC, _STATE_TOPIC, _META_TOPIC):
        match = pattern.fullmatch(topic)
        if match:
            return match.group(1)
    return None


def build_capture(messages: Iterable[Message], *, source: str, panel: str | None) -> Capture:
    """Classify messages for one panel; any other topic is ignored."""
    selected = list(messages)
    panels = {p for p in (_panel_of(m.topic) for m in selected) if p is not None}
    if panel is None:
        if len(panels) > 1:
            raise CaptureError(f"the input covers {len(panels)} panels; choose one with --panel")
        panel = next(iter(panels), None)
    capture = Capture(source)
    for message in sorted(selected, key=lambda m: m.t):
        event_match = _EVENT_TOPIC.fullmatch(message.topic)
        state_match = _STATE_TOPIC.fullmatch(message.topic)
        meta_match = _META_TOPIC.fullmatch(message.topic)
        data = _object(message.payload)
        if event_match and event_match.group(1) == panel:
            slider = capture.slider(event_match.group(2))
            event = _event(message.t, data) if data is not None else None
            if event is None:
                slider.malformed += 1
            else:
                slider.events.append(event)
        elif state_match and state_match.group(1) == panel and data is not None:
            _record_mode(capture.slider(state_match.group(2)), _mode(data.get("mode")))
        elif meta_match and meta_match.group(1) == panel and data is not None:
            # deployment_id and diag are deliberately never read.
            capture.agent_version = _version(data.get("agent_version"))
            capture.panel_firmware = _version(data.get("panel_firmware"))
    return capture


def parse_mosquitto_dump(lines: Iterable[str]) -> list[Message]:
    """Parse ``mosquitto_sub -F '%U %t %p'`` output: ``<unix.ns> <topic> <payload>``."""
    messages: list[Message] = []
    for line in lines:
        line = line.rstrip("\r\n")
        if not line.strip():
            continue
        parts = line.split(" ", 2)
        if len(parts) < 2:
            continue
        try:
            t = float(parts[0])
        except ValueError:
            raise CaptureError(
                "expected lines from mosquitto_sub -F '%U %t %p' (timestamp, topic, payload)"
            ) from None
        messages.append(Message(t, parts[1], parts[2] if len(parts) == 3 else ""))
        if len(messages) > MAX_MESSAGES:
            raise CaptureError(f"more than {MAX_MESSAGES} messages; capture a shorter window")
    return messages


def _iso_seconds(value: object) -> float | None:
    from datetime import datetime

    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.timestamp() if parsed.tzinfo is not None else None


def parse_ha_history(text: str) -> Capture:
    """Parse a Home Assistant ``/api/history/period`` JSON export.

    ``event.*`` rows carry the Action ``event_type`` and payload fields as
    attributes; ``select.*`` rows whose state is a slider mode give the mode.
    Each entity becomes one slider, keyed by its entity ID (never printed).
    The export restates each entity's state at the window start, stamped with
    the start time; an event row fired well before its ``last_changed`` is that
    restated earlier fire, not an event in the window, and is skipped.
    """
    try:
        data = json.loads(text)
    except ValueError:
        raise CaptureError("the history export is not valid JSON") from None
    if not isinstance(data, list) or not all(isinstance(rows, list) for rows in data):
        raise CaptureError("expected the JSON list of lists from /api/history/period")
    rows = [row for group in data for row in group if isinstance(row, dict)]
    capture = Capture("Home Assistant history export")
    events: list[tuple[float, str, Event]] = []
    modes: list[tuple[float, str]] = []
    for row in rows:
        entity_id = row.get("entity_id")
        attributes = row.get("attributes")
        if not isinstance(entity_id, str) or not isinstance(attributes, dict):
            continue
        if entity_id.startswith("event."):
            fired = _iso_seconds(row.get("state"))
            changed = _iso_seconds(row.get("last_changed"))
            if fired is not None and changed is not None and changed - fired > RESTATED_S:
                capture.window_start_rows += 1
                continue
            event = _event(fired, attributes) if fired is not None else None
            if event is not None:
                events.append((event.t, entity_id, event))
        elif entity_id.startswith("select."):
            mode = _mode(row.get("state"))
            changed = _iso_seconds(row.get("last_changed"))
            if mode is not None and changed is not None:
                modes.append((changed, mode))
    if len({entity for _, entity, _ in events}) == 1:
        # One Action entity: its slider mode select belongs to it.
        only = capture.slider(events[0][1])
        for _, mode in sorted(modes):
            _record_mode(only, mode)
    for _, entity_id, event in sorted(events, key=lambda item: item[0]):
        capture.slider(entity_id).events.append(event)
    return capture


def read_file(path: str, panel: str | None, stdin: TextIO) -> Capture:
    if path == "-":
        text = stdin.read()
    else:
        try:
            with open(path, encoding="utf-8") as handle:
                text = handle.read()
        except OSError as exc:
            raise CaptureError(f"cannot read the input file ({exc.strerror})") from None
    if text.lstrip().startswith("["):
        return parse_ha_history(text)
    messages = parse_mosquitto_dump(text.splitlines())
    return build_capture(messages, source="mosquitto_sub dump", panel=panel)


# ---------------------------------------------------------------------------
# Live read-only capture
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BrokerSettings:
    host: str
    port: int
    username: str | None
    password: str | None
    tls: bool
    ca_file: str | None


def topics_for(panel: str) -> list[str]:
    """The only subscriptions live mode makes (``+/state`` is filtered locally)."""
    return [
        f"brilliant/{panel}/virtual_slider/+/event",
        f"brilliant/{panel}/+/state",
        f"brilliant/{panel}/bridge",
    ]


def broker_settings(
    args: argparse.Namespace,
    env: dict[str, str],
    prompt: Callable[[str], str] | None,
) -> BrokerSettings:
    host = args.host or env.get("MQTT_HOST")
    if not host:
        raise CaptureError("set MQTT_HOST (or pass --host) for a live capture")
    try:
        port = int(args.port or env.get("MQTT_PORT", "1883"))
    except ValueError:
        raise CaptureError("MQTT_PORT must be an integer") from None
    username = args.username or env.get("MQTT_USERNAME") or None
    password = env.get("MQTT_PASSWORD") or None
    if username is not None and password is None:
        if prompt is None:
            raise CaptureError("set MQTT_PASSWORD in the environment (never on the command line)")
        password = prompt("MQTT password (not stored): ")
    tls_env = env.get("MQTT_TLS_ENABLED", "0").strip().lower() in ("1", "true", "yes", "on")
    ca_file = args.ca_file or env.get("MQTT_TLS_CA_FILE") or None
    return BrokerSettings(
        host, port, username, password, bool(args.tls or tls_env or ca_file), ca_file
    )


def capture_live(
    panel: str,
    seconds: float,
    settings: BrokerSettings,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[Message]:
    """Subscribe for ``seconds`` and return what arrived. Never publishes."""
    import paho.mqtt.client as mqtt
    from paho.mqtt.enums import CallbackAPIVersion

    messages: list[Message] = []
    connected = threading.Event()
    refused: list[str] = []
    topics = topics_for(panel)

    def on_connect(client: Any, userdata: Any, flags: Any, reason: Any, props: Any) -> None:
        if reason.is_failure:
            refused.append(str(reason))
            connected.set()
            return
        for topic in topics:
            client.subscribe(topic, qos=1)
        connected.set()

    def on_message(client: Any, userdata: Any, message: Any) -> None:
        topic = message.topic
        if topic.endswith("/state") and not _STATE_TOPIC.fullmatch(topic):
            return  # another peripheral's state on this panel
        if len(messages) < MAX_MESSAGES:
            payload = bytes(message.payload).decode("utf-8", "replace")
            messages.append(Message(clock(), topic, payload))

    client = mqtt.Client(
        callback_api_version=CallbackAPIVersion.VERSION2,
        client_id=f"brilliant-capture-{os.urandom(4).hex()}",
        clean_session=True,
    )
    if settings.username is not None:
        client.username_pw_set(settings.username, settings.password)
    if settings.tls:
        try:
            client.tls_set(ca_certs=settings.ca_file)
        except (OSError, ValueError) as exc:
            raise CaptureError(f"cannot set up TLS ({type(exc).__name__})") from None
    client.on_connect = on_connect
    client.on_message = on_message
    try:
        client.connect(settings.host, settings.port, keepalive=30)
    except (OSError, ValueError) as exc:
        raise CaptureError(f"cannot reach the broker ({type(exc).__name__})") from None
    client.loop_start()
    try:
        if not connected.wait(CONNECT_TIMEOUT_S):
            raise CaptureError("the broker did not answer the connection in time")
        if refused:
            raise CaptureError(f"the broker refused the connection ({refused[0]})")
        sleep(seconds)
    finally:
        client.disconnect()
        client.loop_stop()
    return list(messages)


# ---------------------------------------------------------------------------
# Offline evaluation and redacted report
# ---------------------------------------------------------------------------

_MOVEMENT = re.compile(r"swipe_up|swipe_down|brightness_change|step_[0-9]+")


@dataclass(frozen=True)
class Check:
    name: str
    result: str  # "yes", "no" or "inconclusive"
    detail: str


@dataclass(frozen=True)
class Windows:
    mode: str | None
    settle_s: float | None
    settle_source: str
    tap_s: float
    tap_source: str


def windows_for(slider: Slider, args: argparse.Namespace) -> Windows:
    mode = args.mode or (slider.modes[-1] if slider.modes else None)
    if args.settle_window is not None:
        settle, settle_source = args.settle_window, "given"
    elif mode == "virtual_dimmer":
        settle, settle_source = 0.0, "agent default, not read from the panel"
    elif mode in ("stepped", "gesture_50"):
        settle, settle_source = DEFAULT_SETTLE_S, "agent default, not read from the panel"
    else:
        settle, settle_source = None, "unknown without the mode"
    if args.tap_window is not None:
        tap, tap_source = args.tap_window, "given"
    else:
        tap, tap_source = DEFAULT_TAP_WINDOW_S, "agent default, not read from the panel"
    return Windows(mode, settle, settle_source, tap, tap_source)


def evaluate(slider: Slider, windows: Windows, expect: int | None) -> list[Check]:
    """Judge the sequence from the first movement event onward."""
    events = slider.events
    first = next((i for i, e in enumerate(events) if _MOVEMENT.fullmatch(e.event_type)), None)
    checks: list[Check] = []
    if windows.mode == "passthrough" or len(slider.modes) > 1:
        reason = "passthrough publishes no events" if len(slider.modes) <= 1 else "mode changed"
        checks.append(Check("mode", "inconclusive", f"{reason} during the capture"))
    if first is None:
        checks.append(Check("single settled swipe", "no", "no swipe or movement event captured"))
        return checks
    tail = events[first:]
    moves = [e for e in tail if _MOVEMENT.fullmatch(e.event_type)]
    taps = [e for e in tail if e.event_type in TAP_COUNTS]
    if windows.settle_s is None:
        checks.append(
            Check(
                "single settled swipe",
                "inconclusive",
                "mode unknown; pass --mode or --settle-window",
            )
        )
    elif windows.settle_s > 0:
        result = "yes" if len(moves) == 1 else "no"
        checks.append(Check("single settled swipe", result, f"{len(moves)} movement event(s)"))
    else:
        checks.append(
            Check(
                "single settled swipe",
                "yes",
                f"settle window 0: all {len(moves)} movement event(s) publish immediately",
            )
        )
    multi = [e for e in taps if TAP_COUNTS[e.event_type] >= 2]
    if len(multi) != 1:
        checks.append(Check("intended multi-tap", "no", f"{len(multi)} multi-tap event(s)"))
    elif expect is not None and TAP_COUNTS[multi[0].event_type] != expect:
        checks.append(Check("intended multi-tap", "no", f"got {multi[0].event_type}"))
    elif any(e.t > multi[0].t for e in moves):
        checks.append(Check("intended multi-tap", "no", "movement followed the tap"))
    else:
        checks.append(Check("intended multi-tap", "yes", multi[0].event_type))
    extra = [e.event_type for e in taps if not multi or e is not multi[0]]
    checks.append(
        Check(
            "no extra bottom tap",
            "no" if extra else "yes",
            f"extra: {', '.join(extra)}" if extra else "no other tap event",
        )
    )
    seqs = [e.fields["seq"] for e in events if "seq" in e.fields]
    if slider.malformed:
        checks.append(
            Check("complete capture", "inconclusive", f"{slider.malformed} malformed event(s)")
        )
    elif len(seqs) == len(events) and seqs:
        gaps = sum(b - a - 1 for a, b in pairwise(seqs) if b > a)
        backwards = any(b <= a for a, b in pairwise(seqs))
        if gaps or backwards:
            detail = (
                f"{gaps} missing event(s)" if gaps else "seq went backwards; did the agent restart?"
            )
            checks.append(Check("complete capture", "inconclusive", detail))
        else:
            checks.append(Check("complete capture", "yes", f"seq {seqs[0]}-{seqs[-1]} contiguous"))
    else:
        checks.append(Check("complete capture", "inconclusive", "events carry no seq numbers"))
    return checks


def verdict(checks: Sequence[Check]) -> str:
    results = {check.result for check in checks}
    if "no" in results:
        return "no"
    return "inconclusive" if "inconclusive" in results else "yes"


def _seconds(value: float | None) -> str:
    return "unknown" if value is None else f"{value:.2f}"


def report(capture: Capture, args: argparse.Namespace, out: TextIO) -> int:
    expect = EXPECT.get(args.expect) if args.expect else None
    out.write(
        "brilliant-mqtt slider event capture (redacted: no panel, broker, IDs or clock time)\n"
    )
    out.write(f"source: {capture.source}\n")
    out.write(f"agent_version: {args.agent_version or capture.agent_version or 'unknown'}\n")
    out.write(f"panel_firmware: {capture.panel_firmware or 'unknown'}\n")
    if capture.window_start_rows:
        out.write(
            f"{capture.window_start_rows} window-start row(s) restating an earlier event"
            " were skipped\n"
        )
    keys = [key for key, slider in capture.sliders.items() if slider.events or slider.malformed]
    if args.slider is not None:
        keys = [key for key in keys if key == args.slider]
    if not keys:
        out.write("no slider Action events captured\n")
        if capture.source.startswith("live"):
            out.write(
                "check the panel slug, that the slider is in a virtual mode, and that this"
                " MQTT user may read brilliant/<panel>/#\n"
            )
        out.write("evaluation: inconclusive\n")
        return EXIT_INCONCLUSIVE
    outcomes: list[str] = []
    for number, key in enumerate(keys, start=1):
        slider = capture.sliders[key]
        windows = windows_for(slider, args)
        out.write(
            f"\nslider {number}: mode={windows.mode or 'unknown'}"
            f" settle_window_s={_seconds(windows.settle_s)} ({windows.settle_source})"
            f" tap_window_s={_seconds(windows.tap_s)} ({windows.tap_source})\n"
        )
        start = slider.events[0].t if slider.events else 0.0
        first_move = next((e.t for e in slider.events if _MOVEMENT.fullmatch(e.event_type)), None)
        for event in slider.events:
            offset = round((event.t - start) * 1000)
            extras = " ".join(
                f"{name}={event.fields[name]}" for name in _EVENT_FIELDS if name in event.fields
            )
            note = (
                "  (before the swipe; not evaluated)"
                if first_move is not None and event.t < first_move
                else ""
            )
            out.write(f"  +{offset:>6} ms  {event.event_type:<17} {extras}{note}".rstrip() + "\n")
        checks = evaluate(slider, windows, expect)
        outcome = verdict(checks)
        outcomes.append(outcome)
        out.write(
            f"evaluation (slider {number}): single settled swipe + intended multi-tap,"
            f" no extra bottom tap: {outcome}\n"
        )
        for check in checks:
            out.write(f"  - {check.name}: {check.result} ({check.detail})\n")
    if "no" in outcomes:
        return EXIT_NO
    return EXIT_INCONCLUSIVE if "inconclusive" in outcomes else EXIT_YES


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tools.capture_slider_events",
        description="Read-only, redacted capture of virtual-slider Action events (#246).",
    )
    parser.add_argument(
        "--panel",
        help="panel slug (the <panel> in brilliant/<panel>/...); picks one panel in a dump",
    )
    parser.add_argument(
        "--from-file",
        metavar="PATH",
        help="replay a mosquitto_sub -F '%%U %%t %%p' dump or HA history JSON ('-' = stdin)",
    )
    parser.add_argument(
        "--seconds", type=float, default=60.0, help=f"live window, 1-{MAX_SECONDS} s (default 60)"
    )
    parser.add_argument("--host", help="broker host (default $MQTT_HOST)")
    parser.add_argument("--port", help="broker port (default $MQTT_PORT or 1883)")
    parser.add_argument(
        "--username",
        help="broker user (default $MQTT_USERNAME); password only via $MQTT_PASSWORD or prompt",
    )
    parser.add_argument(
        "--tls", action="store_true", help="verified TLS (also $MQTT_TLS_ENABLED=1)"
    )
    parser.add_argument("--ca-file", help="CA bundle for TLS (default $MQTT_TLS_CA_FILE)")
    parser.add_argument("--slider", help="report only this slider_id (it is still not printed)")
    parser.add_argument(
        "--mode", choices=MODES, help="slider mode, when the capture has no retained state"
    )
    parser.add_argument(
        "--settle-window", type=float, help="settle_window_s from VIRTUAL_SLIDERS_JSON, if set"
    )
    parser.add_argument(
        "--tap-window", type=float, help="tap_window_s from VIRTUAL_SLIDERS_JSON, if set"
    )
    parser.add_argument(
        "--expect",
        choices=sorted(EXPECT, key=EXPECT.__getitem__),
        help="the multi-tap you performed",
    )
    parser.add_argument(
        "--agent-version", help="agent version, when the capture has no bridge meta"
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    env: dict[str, str] | None = None,
    stdin: TextIO = sys.stdin,
    out: TextIO = sys.stdout,
    err: TextIO = sys.stderr,
    live: Callable[[str, float, BrokerSettings], list[Message]] = capture_live,
    prompt: Callable[[str], str] | None = None,
) -> int:
    parser = _parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return EXIT_ERROR if exc.code else EXIT_YES
    environ = dict(os.environ) if env is None else env
    if prompt is None and env is None and stdin.isatty():
        prompt = getpass.getpass
    try:
        for name in ("settle_window", "tap_window"):
            value = getattr(args, name)
            if value is not None and not 0 <= value <= 10:
                raise CaptureError(f"--{name.replace('_', '-')} must be 0-10 seconds")
        if args.agent_version is not None and not _VERSION.fullmatch(args.agent_version):
            raise CaptureError("--agent-version must look like a version string")
        if args.panel is not None and not _PANEL.fullmatch(args.panel):
            raise CaptureError("--panel must be a panel slug without MQTT wildcards")
        if args.from_file is not None:
            capture = read_file(args.from_file, args.panel, stdin)
        elif args.panel is None:
            raise CaptureError("pass --panel for a live capture, or --from-file to replay one")
        else:
            if not 1 <= args.seconds <= MAX_SECONDS:
                raise CaptureError(f"--seconds must be 1-{MAX_SECONDS}")
            settings = broker_settings(args, environ, prompt)
            err.write(f"capturing for {args.seconds:g} s; swipe once, then double- or triple-tap\n")
            messages = live(args.panel, args.seconds, settings)
            capture = build_capture(
                messages, source=f"live MQTT subscribe, {args.seconds:g} s window", panel=args.panel
            )
    except CaptureError as exc:
        err.write(f"error: {exc}\n")
        return EXIT_ERROR
    return report(capture, args, out)


if __name__ == "__main__":
    sys.exit(main())
