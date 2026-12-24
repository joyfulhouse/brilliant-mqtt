"""Virtual HMI / Detached Slider Controller for Brilliant panels and BLE mesh switches.

Provides full-resolution capacitive slider virtualization, multi-tap gesture
classification, and runtime mode switching for:

1. **Panel Faceplate Sliders** (``faceplate_peripheral`` -> ``slider_config:<idx>``)
2. **BLE Mesh Switches / Dimmers** (``ble_mesh`` -> ``switch_config:<mac>`` -> ``slider_config``)

Architecture
------------
- **Virtual Dimmer Hosting (1-255, stepped, or center-return gestures):**
  For each configured slider in a virtual mode, the daemon hosts a local
  virtual peripheral (``vs_dimmer_<slider_id>``, ``peripheral_type=27``) on the
  panel's Thrift bus and binds the physical slider's ``CapTouchSliderConfig``
  Thrift struct to it. Before overwriting any ``CapTouchSliderConfig``, the daemon
  reads and persists the original Thrift payload so switching to
  ``PASSTHROUGH`` (or removing a slider from ``VIRTUAL_SLIDERS_JSON``) restores
  the exact original hardware binding.
- **Multi-Tap Classification (Single / Double / Triple / Quadruple / Quintuple):**
  Supports both:
  * **Hardware multi-tap scenes (0x0404 BLE / faceplate scene bindings):**
    Lossless listener on ``execution_peripheral`` -> ``last_executed_scene_id``
    seeded at startup so pre-existing scene timestamps never fire phantom taps.
  * **Virtual peripheral ``on`` toggle counting:**
    When a slider is bound solely to the virtual peripheral without separate
    scene bindings, consecutive ``on`` toggles within ``tap_window_s`` are
    classified into ``single_tap``, ``double_tap``, ``triple_tap``,
    ``quadruple_tap``, or ``quintuple_tap``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from brilliant_mqtt.bus_fence import fence_bus_start, run_bounded
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import atomic_write_json
from brilliant_mqtt.discovery import availability_topic, device_block, state_topic
from brilliant_mqtt.model import BrilliantDevice, CaptureProvenance
from brilliant_mqtt.protocols import (
    BusClient,
    MqttClient,
    VirtualPeripheralHostProtocol,
    VirtualPeripheralSpec,
)
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.slider_config import (
    decode_slider_config_target as decode_slider_config_target,
)
from brilliant_mqtt.slider_config import (
    encode_slider_config as encode_slider_config,
)
from brilliant_mqtt.write_admission import AdmissionTicket, Superseded, WriteCancelled, WriteResult

logger = logging.getLogger(__name__)

VIRTUAL_DIMMER_PERIPHERAL_TYPE = 27  # PeripheralType.LIGHT

_BOTTOM_OUT_WINDOW_S = 0.75
_DEFAULT_SETTLE_S = 0.40
# A later event waits at most this long for an earlier one still writing its
# spring-back, so one wedged hosted write cannot silence the slider.
_EMIT_ORDER_WAIT_S = 5.0
# How long shutdown waits for cancelled timers and notifications. A hosted
# write may ignore cancellation and must not hold up session teardown (#391).
_SHUTDOWN_WAIT_S = 5.0
# How long the start may wait for the first writes to a hosted slider (#391).
_HOSTED_WRITE_TIMEOUT_S = 10.0

_TAP_COUNT_NAMES: dict[int, str] = {
    1: "single_tap",
    2: "double_tap",
    3: "triple_tap",
    4: "quadruple_tap",
    5: "quintuple_tap",
}


class SliderMode(str, Enum):
    """Operating mode of a physical capacitive slider."""

    VIRTUAL_DIMMER = "virtual_dimmer"
    VIRTUAL = VIRTUAL_DIMMER  # Compatibility with the original Python API.
    STEPPED = "stepped"
    GESTURE_50 = "gesture_50"
    PASSTHROUGH = "passthrough"

    @classmethod
    def _missing_(cls, value: object) -> SliderMode | None:
        return cls.VIRTUAL_DIMMER if value == "virtual" else None


_VALID_MODES = ("virtual", *(mode.value for mode in SliderMode))
_VIRTUAL_SUBMODES = (SliderMode.STEPPED.value, SliderMode.GESTURE_50.value)


# ---------------------------------------------------------------------------
# Brightness / raw intensity scaling helpers (single source of truth)
# ---------------------------------------------------------------------------


def raw_to_brightness(raw: int, min_raw: int = 100, max_raw: int = 1000) -> int:
    """Convert raw Brilliant intensity (``min_raw..max_raw``) to HA ``1..255``."""
    span = max(1, max_raw - min_raw)
    clamped = max(min_raw, min(max_raw, raw))
    scaled = round(((clamped - min_raw) / span) * 254) + 1
    return max(1, min(255, scaled))


def brightness_to_raw(brightness: int, min_raw: int = 100, max_raw: int = 1000) -> int:
    """Convert HA brightness (``1..255``) to raw Brilliant intensity."""
    span = max(1, max_raw - min_raw)
    clamped = max(1, min(255, brightness))
    raw = round(((clamped - 1) / 254) * span) + min_raw
    return max(min_raw, min(max_raw, raw))


# ---------------------------------------------------------------------------
# Configuration & Runtime State Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VirtualSliderSpec:
    """Configuration for a single physical capacitive slider."""

    slider_id: str
    name: str
    config_device_id: str
    config_peripheral_id: str
    config_var_name: str
    slider_index: int = 0
    load_device_id: str = ""
    load_peripheral_id: str = ""
    min_raw: int = 100
    max_raw: int = 1000
    num_steps: int = 5
    step_delta_threshold: int = 40
    swipe_delta_threshold: int = 150
    tap_window_s: float = 0.45
    settle_window_s: float | None = None
    default_mode: SliderMode = SliderMode.VIRTUAL
    scene_single_tap: str = ""
    scene_double_tap: str = ""

    def __post_init__(self) -> None:
        if not 1 <= self.num_steps <= 255:
            raise ValueError("num_steps must be 1..255")
        if not 0 <= self.min_raw < self.max_raw:
            raise ValueError("min_raw must be nonnegative and less than max_raw")

    @property
    def center_raw(self) -> int:
        # The LED scale starts at zero even when the dimmer has a minimum.
        return self.max_raw // 2

    def step_raw(self, step: int) -> int:
        if self.num_steps == 1:
            return self.max_raw
        return self.min_raw + round(
            (step - 1) * (self.max_raw - self.min_raw) / (self.num_steps - 1)
        )

    def nearest_step(self, raw: int, previous: int | None = None) -> int:
        if self.num_steps == 1:
            return 1
        spacing = (self.max_raw - self.min_raw) / (self.num_steps - 1)
        # Hold the previous notch through small reversals near a midpoint.
        margin = min(max(0, self.step_delta_threshold), spacing / 4)
        if previous is not None and abs(raw - self.step_raw(previous)) < spacing / 2 + margin:
            return previous
        return max(1, min(self.num_steps, 1 + round((raw - self.min_raw) / spacing)))

    @property
    def virtual_peripheral_id(self) -> str:
        """The peripheral_id of the hosted virtual dimmer for this slider."""
        return f"vs_dimmer_{self.slider_id}"

    def virtual_slider_config_b64(self, host_device_id: str) -> str:
        """Return base64 ``CapTouchSliderConfig`` pointing at the virtual peripheral."""
        return encode_slider_config(
            host_device_id,
            self.virtual_peripheral_id,
            slider_index=self.slider_index,
            double_tap_scene_id=self.scene_double_tap,
        )

    def passthrough_slider_config_b64(self, default_device_id: str = "") -> str:
        """Return base64 ``CapTouchSliderConfig`` pointing at the fallback load."""
        if not self.load_peripheral_id:
            return ""
        dev_id = self.load_device_id or default_device_id
        return encode_slider_config(
            dev_id,
            self.load_peripheral_id,
            slider_index=self.slider_index,
            double_tap_scene_id=self.scene_double_tap,
        )

    def raw_to_brightness(self, raw: int) -> int:
        """Convert raw Brilliant intensity to HA brightness (1-255)."""
        return raw_to_brightness(raw, self.min_raw, self.max_raw)

    def brightness_to_raw(self, brightness: int) -> int:
        """Convert HA brightness (1-255) to raw Brilliant intensity."""
        return brightness_to_raw(brightness, self.min_raw, self.max_raw)

    @classmethod
    def for_ble_switch(
        cls,
        slider_id: str,
        name: str,
        switch_id: str,
        *,
        load_peripheral_id: str = "",
        default_mode: SliderMode = SliderMode.VIRTUAL,
        scene_single_tap: str = "",
        scene_double_tap: str = "",
        min_raw: int = 100,
        max_raw: int = 1000,
        num_steps: int = 5,
        step_delta_threshold: int = 40,
        swipe_delta_threshold: int = 150,
        tap_window_s: float = 0.45,
        settle_window_s: float | None = None,
    ) -> VirtualSliderSpec:
        """Build a :class:`VirtualSliderSpec` for a BLE mesh switch (``switch_config:<id>``)."""
        cfg_periph = (
            switch_id if switch_id.startswith("switch_config:") else f"switch_config:{switch_id}"
        )
        return cls(
            slider_id=slider_id,
            name=name,
            config_device_id="ble_mesh",
            config_peripheral_id=cfg_periph,
            config_var_name="slider_config",
            load_device_id="ble_mesh" if load_peripheral_id else "",
            load_peripheral_id=load_peripheral_id,
            min_raw=min_raw,
            max_raw=max_raw,
            num_steps=num_steps,
            step_delta_threshold=step_delta_threshold,
            swipe_delta_threshold=swipe_delta_threshold,
            tap_window_s=tap_window_s,
            settle_window_s=settle_window_s,
            default_mode=default_mode,
            scene_single_tap=scene_single_tap,
            scene_double_tap=scene_double_tap,
        )

    @classmethod
    def for_panel_slider(
        cls,
        slider_id: str,
        name: str,
        panel_device_id: str,
        slider_index: int,
        *,
        load_device_id: str = "",
        load_peripheral_id: str = "",
        default_mode: SliderMode = SliderMode.VIRTUAL,
        scene_single_tap: str = "",
        scene_double_tap: str = "",
        min_raw: int = 100,
        max_raw: int = 1000,
        num_steps: int = 5,
        step_delta_threshold: int = 40,
        swipe_delta_threshold: int = 150,
        tap_window_s: float = 0.45,
        settle_window_s: float | None = None,
    ) -> VirtualSliderSpec:
        """Build a :class:`VirtualSliderSpec` for a wired panel faceplate slider."""
        if slider_index < 0 or slider_index > 3:
            raise ValueError(f"slider_index must be 0..3, got {slider_index}")
        return cls(
            slider_id=slider_id,
            name=name,
            config_device_id=panel_device_id,
            config_peripheral_id="faceplate_peripheral",
            config_var_name=f"slider_config:{slider_index}",
            slider_index=slider_index,
            load_device_id=load_device_id or (panel_device_id if load_peripheral_id else ""),
            load_peripheral_id=load_peripheral_id,
            min_raw=min_raw,
            max_raw=max_raw,
            num_steps=num_steps,
            step_delta_threshold=step_delta_threshold,
            swipe_delta_threshold=swipe_delta_threshold,
            tap_window_s=tap_window_s,
            settle_window_s=settle_window_s,
            default_mode=default_mode,
            scene_single_tap=scene_single_tap,
            scene_double_tap=scene_double_tap,
        )


@dataclass
class VirtualSliderState:
    """Mutable runtime state for a single virtual slider."""

    mode: SliderMode = SliderMode.VIRTUAL
    brightness: int = 255
    raw_intensity: int = 1000
    step: int = 5
    is_on: bool = True
    last_event: str | None = None
    event_seq: int = 0
    original_slider_config: str | None = None
    binding_ready: bool = False
    mesh_deferred: bool = False
    # Set only on stepped event snapshots: the step reported before the move.
    previous_step: int | None = None

    def set_position(self, spec: VirtualSliderSpec, raw: int, *, dragging: bool = False) -> None:
        if self.mode is SliderMode.STEPPED:
            self.step = spec.nearest_step(raw, self.step if dragging else None)
            raw = spec.step_raw(self.step)
        else:
            if self.mode is SliderMode.GESTURE_50:
                raw = spec.center_raw
            self.step = max(1, round(spec.raw_to_brightness(raw) / 255 * spec.num_steps))
        self.raw_intensity = raw
        self.brightness = spec.raw_to_brightness(raw)


@dataclass(frozen=True)
class OrphanedSliderBinding:
    """Saved original slider binding for a slider removed from configuration."""

    config_device_id: str
    config_peripheral_id: str
    config_var_name: str
    original_slider_config: str
    slider_id: str | None
    mesh_deferred: bool = False


# ---------------------------------------------------------------------------
# Per-Slider Gesture & Multi-Tap Classifier
# ---------------------------------------------------------------------------


class _SliderClassifier:
    """Classifies raw peripheral updates and scene executions into HA state + events."""

    def __init__(
        self,
        spec: VirtualSliderSpec,
        state: VirtualSliderState,
        on_classified: Callable[[VirtualSliderState], Awaitable[None]],
        set_variable: Callable[[str, int], Awaitable[None]],
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._spec = spec
        self._state = state
        self._on_classified = on_classified
        self._set_variable = set_variable
        self._clock = clock
        self._sleep = sleep

        self._tap_count = 0
        self._mode_epoch = 0
        self._position_epoch = 0
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False
        self._tap_timer: asyncio.Task[None] | None = None
        self._intensity_timer: asyncio.Task[None] | None = None
        self._last_Tap_ts: float = 0.0
        self._last_intensity_ts = float("-inf")
        self._baseline_raw: int = state.raw_intensity
        # Classified events publish in classification order, even when an
        # earlier event is still waiting on its hosted spring-back write.
        self._emit_tail: asyncio.Future[None] | None = None

    def _reserve_emission(self) -> tuple[asyncio.Future[None] | None, asyncio.Future[None]]:
        prior = self._emit_tail
        turn: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._emit_tail = turn
        return prior, turn

    async def _publish_in_turn(
        self,
        prior: asyncio.Future[None] | None,
        event: str,
        settled: VirtualSliderState | None = None,
    ) -> None:
        """Publish after *prior*; without *settled*, snapshot the state then."""
        if prior is not None and not prior.done():
            # wait() never cancels the earlier turn if this task is cancelled.
            await asyncio.wait((prior,), timeout=_EMIT_ORDER_WAIT_S)
            if not prior.done():
                logger.warning(
                    "virtual slider %s: earlier event still writing; publishing %s",
                    self._spec.slider_id,
                    event,
                )
        if self._closed:
            # A stuck write returned late. Its state is older than what the
            # next session may have saved.
            return
        self._state.last_event = event
        self._state.event_seq += 1
        await self._on_classified(settled if settled is not None else replace(self._state))

    def _release_emission(self, turn: asyncio.Future[None]) -> None:
        if not turn.done():
            turn.set_result(None)
        if self._emit_tail is turn:
            self._emit_tail = None

    def _start_timer(self, timer: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(timer)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def shutdown(self) -> None:
        """Stop pending timers and any notifications still being published."""
        self._closed = True
        self._mode_epoch += 1
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            done, pending = await asyncio.wait(tasks, timeout=_SHUTDOWN_WAIT_S)
            await asyncio.gather(*done, return_exceptions=True)
            if pending:
                logger.error(
                    "virtual slider %s: %d task(s) did not stop in time; closing anyway",
                    self._spec.slider_id,
                    len(pending),
                )
            for task in pending:
                fence_bus_start(task)

    def cancel(self, *, preserve_contact: bool = False) -> None:
        """Cancel any pending tap-window or intensity settle timer."""
        self._mode_epoch += 1
        if self._tap_timer is not None and not self._tap_timer.done():
            self._tap_timer.cancel()
        self._tap_timer = None
        self._tap_count = 0
        if not preserve_contact:
            self._last_intensity_ts = float("-inf")
        self.cancel_intensity(self._state.raw_intensity)

    def cancel_intensity(self, new_raw: int | None = None) -> None:
        """Cancel any pending intensity settle timer and optionally update baseline."""
        self._position_epoch += 1
        if self._intensity_timer is not None and not self._intensity_timer.done():
            self._intensity_timer.cancel()
        self._intensity_timer = None
        if new_raw is not None:
            # HA feedback changes the baseline, but the finger may still be down.
            self._baseline_raw = new_raw

    async def handle_virtual_var_set(self, var_name: str, value: Any) -> None:
        """Handle an external set on the hosted virtual peripheral (``on`` or ``intensity``)."""
        if self._state.mode is SliderMode.PASSTHROUGH:
            return
        now = self._clock()
        if var_name == "intensity":
            try:
                raw_val = int(value)
            except (TypeError, ValueError):
                return
            await self._process_intensity(raw_val, now)
        elif var_name == "on":
            try:
                on_val = int(value)
            except (TypeError, ValueError):
                return
            if on_val not in (0, 1):
                return
            bottom_contact = now - self._last_intensity_ts <= _BOTTOM_OUT_WINDOW_S
            if not on_val:
                snap_to_min = bottom_contact and self._state.mode is not SliderMode.GESTURE_50
                if snap_to_min:
                    self.cancel_intensity()
                # Keep the hosted target receptive to downward slides, even
                # when the logical MQTT light is off.
                mode_epoch = self._mode_epoch
                position_epoch = self._position_epoch
                await self._set_variable("on", 1)
                if mode_epoch != self._mode_epoch:
                    return
                if snap_to_min and position_epoch == self._position_epoch:
                    await self._emit_locked_intensity(self._spec.min_raw, bottom_contact=True)
            if bottom_contact:
                return
            # A return from the bottom zone can report ON without a tap.
            if on_val and self._state.is_on and self._tap_count == 0:
                return
            self._state.is_on = not self._state.is_on
            if not self._spec.scene_single_tap:
                self._record_tap(now)

    async def handle_scene_executed(self, scene_id: str) -> None:
        """Handle a ``last_executed_scene_id`` bus notification matching this slider."""
        if self._state.mode is SliderMode.PASSTHROUGH:
            return
        now = self._clock()
        if scene_id == self._spec.scene_single_tap and self._spec.scene_single_tap:
            self._record_tap(now, count_increment=1)
        elif scene_id == self._spec.scene_double_tap and self._spec.scene_double_tap:
            self._record_tap(now, count_increment=2)

    def _record_tap(self, now: float, count_increment: int = 1) -> None:
        if now - self._last_Tap_ts > self._spec.tap_window_s * 1.5:
            self._tap_count = 0
        self._tap_count = min(5, self._tap_count + count_increment)
        self._last_Tap_ts = now

        if self._tap_timer is not None and not self._tap_timer.done():
            self._tap_timer.cancel()
        self._tap_timer = self._start_timer(self._finalize_tap())

    async def _finalize_tap(self) -> None:
        try:
            await self._sleep(self._spec.tap_window_s)
        except asyncio.CancelledError:
            return
        self._tap_timer = None
        count = self._tap_count
        self._tap_count = 0
        if count <= 0:
            return
        ev = _TAP_COUNT_NAMES.get(min(5, count), "single_tap")
        prior, turn = self._reserve_emission()
        try:
            await self._publish_in_turn(prior, ev)
        finally:
            self._release_emission(turn)

    async def _process_intensity(self, raw_val: int, now: float) -> None:
        mode = self._state.mode
        settle = self._spec.settle_window_s
        if settle is None:
            settle = 0.0 if mode is SliderMode.VIRTUAL_DIMMER else _DEFAULT_SETTLE_S
        if (
            self._intensity_timer is None or self._intensity_timer.done()
        ) and now - self._last_intensity_ts > max(0.35, settle * 1.5):
            self._baseline_raw = self._state.raw_intensity
        self._last_intensity_ts = now
        self.cancel_intensity()
        if settle <= 0:
            await self._emit_locked_intensity(raw_val)
        else:
            self._intensity_timer = self._start_timer(self._finalize_intensity(raw_val, settle))

    async def _finalize_intensity(self, raw_val: int, settle: float) -> None:
        try:
            await self._sleep(settle)
        except asyncio.CancelledError:
            return
        # Settled input is classified. Later input, feedback or mode changes
        # must not cancel it while the spring-back write or event is in flight.
        if self._intensity_timer is asyncio.current_task():
            self._intensity_timer = None
        await self._emit_locked_intensity(raw_val)

    async def _emit_locked_intensity(self, raw_val: int, *, bottom_contact: bool = False) -> None:
        st = self._state
        previous = st.step
        st.set_position(self._spec, raw_val, dragging=True)
        target = st.raw_intensity
        # Bottom contact arrives as "on", so the host still has the last drag value.
        write_back = bottom_contact or raw_val != target
        # Classify before the write: a mode change or feedback during the
        # awaited write must not reinterpret input that settled in this mode.
        event: str | None
        if st.mode is SliderMode.GESTURE_50:
            event = None
            if raw_val != target:
                event = "swipe_up" if raw_val > target else "swipe_down"
        elif st.mode is SliderMode.STEPPED:
            event = None if previous == st.step else f"step_{st.step}"
        else:
            # Keep existing dimmer automations that listen for steps and swipes.
            delta = raw_val - self._baseline_raw
            event = "brightness_change"
            if abs(delta) >= self._spec.swipe_delta_threshold:
                event = "swipe_up" if delta > 0 else "swipe_down"
                self._baseline_raw = raw_val
            elif abs(delta) >= self._spec.step_delta_threshold:
                event = f"step_{st.step}"
                self._baseline_raw = raw_val
        settled = None
        if event is not None:
            from_step = previous if st.mode is SliderMode.STEPPED else None
            settled = replace(st, last_event=event, previous_step=from_step)
        if settled is None or event is None:
            if write_back:
                await self._set_variable("intensity", target)
            return
        prior, turn = self._reserve_emission()
        try:
            if write_back:
                await self._set_variable("intensity", target)
            await self._publish_in_turn(prior, event, settled)
        finally:
            self._release_emission(turn)


# ---------------------------------------------------------------------------
# Virtual Slider Controller (Orchestrator)
# ---------------------------------------------------------------------------

VirtualHostFactory = Callable[
    [VirtualPeripheralSpec, Callable[[str, Any], Awaitable[None]]],
    VirtualPeripheralHostProtocol,
]


def _validate_spec_ownership(specs: list[VirtualSliderSpec]) -> None:
    targets = {(s.config_device_id, s.config_peripheral_id, s.config_var_name) for s in specs}
    if len(targets) != len(specs) or len({s.slider_id for s in specs}) != len(specs):
        raise ValueError("Virtual sliders must have unique IDs and physical targets")


@runtime_checkable
class _MeshSliderReadback(Protocol):
    async def get_slider_readback(self, peripheral_id: str) -> BrilliantDevice | None: ...


class VirtualSliderController:
    """Manages virtual peripherals, slider bindings, gesture classification, and MQTT entities."""

    def __init__(
        self,
        bus: BusClient,
        mqtt: MqttClient,
        panel: str,
        own_device_id: str,
        specs: list[VirtualSliderSpec],
        host_factory: VirtualHostFactory,
        state_path: Path | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        *,
        owned_topics: RetainedTopicLedger | None = None,
        want_device: Callable[[str], bool] | None = None,
        is_mesh_leader: Callable[[], bool] = lambda: True,
        mesh_native_ready: Callable[[], bool] = lambda: True,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        self._bus = bus
        self._mqtt = mqtt
        self._panel = panel
        self._own_device_id = own_device_id
        _validate_spec_ownership(specs)
        self._specs: dict[str, VirtualSliderSpec] = {s.slider_id: s for s in specs}
        self._host_factory = host_factory
        self._state_path = state_path
        self._clock = clock
        self._clock_ms = clock_ms
        self._sleep = sleep
        self._owned_topics = owned_topics
        self._want_device = want_device
        self._is_mesh_leader = is_mesh_leader
        self._mesh_native_ready = mesh_native_ready

        self._states: dict[str, VirtualSliderState] = {}
        self._orphaned_bindings: dict[str, OrphanedSliderBinding] = {}
        self._hosts: dict[str, VirtualPeripheralHostProtocol] = {}
        self._classifiers: dict[str, _SliderClassifier] = {}
        self._last_exec_scene_ts: int | None = None
        # Wall time before a seed that failed: the last scene up to then is unknown.
        self._exec_seed_failed_ms: int | None = None
        self._callbacks_registered = False
        self._last_persisted_snapshot: dict[str, Any] | None = None

        for s in specs:
            self._states[s.slider_id] = VirtualSliderState(
                mode=s.default_mode,
                brightness=255,
                raw_intensity=s.max_raw,
                step=s.num_steps,
                is_on=True,
            )
        self._load_state()

    def state_for(self, slider_id: str) -> VirtualSliderState:
        """Return current state for *slider_id*."""
        return self._states[slider_id]

    def _register_callbacks(self) -> None:
        if self._callbacks_registered:
            return
        self._bus.on_change(
            self.on_bus_device_change,
            coalesce_pushes=False,
            want_device=self._want_device,
        )
        self._mqtt.on_command(self.on_mqtt_command)
        self._callbacks_registered = True

    # ------------------------------------------------------------------
    # Persistence (atomic + changed-only)
    # ------------------------------------------------------------------

    def _load_state(self) -> None:
        if self._state_path is None or not self._state_path.exists():
            return
        try:
            data = json.loads(self._state_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ValueError("Cannot safely load virtual slider recovery state") from exc
        if not _valid_persisted_state(data):
            raise ValueError("Invalid virtual slider recovery state; preserve it for recovery")
        self._last_persisted_snapshot = data
        for sid, entry in data.items():
            if not isinstance(entry, dict):
                continue
            orig_cfg = entry.get("original_slider_config")
            orig_str = str(orig_cfg) if isinstance(orig_cfg, str) and orig_cfg else None
            cfg_dev = str(entry.get("config_device_id", ""))
            cfg_periph = str(entry.get("config_peripheral_id", ""))
            cfg_var = str(entry.get("config_var_name", ""))
            spec = self._specs.get(sid)
            recovery_only = entry.get("orphaned") is True or "mode" not in entry
            retargeted = spec is not None and (cfg_dev, cfg_periph, cfg_var) != (
                spec.config_device_id,
                spec.config_peripheral_id,
                spec.config_var_name,
            )
            if recovery_only or sid not in self._states or retargeted:
                if orig_str and cfg_dev and cfg_periph and cfg_var:
                    # A logical ID can move; keep the old physical backup in its own row.
                    orphan_id = str(sid)
                    while (
                        orphan_id in self._states
                        or orphan_id in self._orphaned_bindings
                        or (orphan_id in data and orphan_id != sid)
                    ):
                        orphan_id = "orphan:" + orphan_id
                    self._orphaned_bindings[orphan_id] = OrphanedSliderBinding(
                        config_device_id=cfg_dev,
                        config_peripheral_id=cfg_periph,
                        config_var_name=cfg_var,
                        original_slider_config=orig_str,
                        slider_id=(
                            entry.get("slider_id")
                            if entry.get("orphaned") is True
                            else (None if recovery_only else sid)
                        ),
                    )
                if recovery_only or sid not in self._states:
                    continue
            st = self._states[sid]
            spec = self._specs[sid]
            mode_str = entry.get("mode")
            if mode_str == "virtual" and entry.get("virtual_mode") in _VIRTUAL_SUBMODES:
                mode_str = entry["virtual_mode"]
            if mode_str in _VALID_MODES:
                st.mode = SliderMode(mode_str)
            if isinstance(entry.get("brightness"), int):
                st.brightness = max(1, min(255, int(entry["brightness"])))
                st.raw_intensity = spec.brightness_to_raw(st.brightness)
            if isinstance(entry.get("step"), int):
                st.step = max(1, min(spec.num_steps, int(entry["step"])))
            if isinstance(entry.get("is_on"), bool):
                st.is_on = bool(entry["is_on"])
            if orig_str is not None and not retargeted:
                st.original_slider_config = orig_str

    def _build_persisted_snapshot(self) -> dict[str, Any]:
        data: dict[str, Any] = {}
        for sid, st in self._states.items():
            spec = self._specs[sid]
            # Older agents reject the entire recovery file if an unbound row
            # uses any mode other than virtual or passthrough.
            data[sid] = {
                "mode": "passthrough" if st.mode is SliderMode.PASSTHROUGH else "virtual",
                "brightness": st.brightness,
                "step": st.step,
                "is_on": st.is_on,
                "original_slider_config": st.original_slider_config,
                "config_device_id": spec.config_device_id,
                "config_peripheral_id": spec.config_peripheral_id,
                "config_var_name": spec.config_var_name,
            }
            if st.mode.value in _VIRTUAL_SUBMODES:
                data[sid]["virtual_mode"] = st.mode.value
        for sid, orphan in self._orphaned_bindings.items():
            data[sid] = {
                "orphaned": True,
                "slider_id": orphan.slider_id,
                "original_slider_config": orphan.original_slider_config,
                "config_device_id": orphan.config_device_id,
                "config_peripheral_id": orphan.config_peripheral_id,
                "config_var_name": orphan.config_var_name,
            }
        return data

    def _save_state_if_changed(self) -> bool:
        if self._state_path is None:
            return False
        snapshot = self._build_persisted_snapshot()
        if snapshot == self._last_persisted_snapshot:
            return True
        try:
            atomic_write_json(self._state_path, snapshot)
            self._last_persisted_snapshot = snapshot
            return True
        except Exception as exc:
            logger.warning("Failed to save virtual slider state to %s: %s", self._state_path, exc)
            return False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def _seed_execution_timestamp(self) -> None:
        """Seed ``_last_exec_scene_ts`` from the bus so startup state does not replay."""
        started_ms = self._clock_ms()
        for dev_id in (self._own_device_id, "configuration_virtual_device"):
            if not dev_id:
                continue
            try:
                exec_dev = await self._bus.get_peripheral(dev_id, "execution_peripheral")
            except Exception:
                # The next device may only know of an older scene than this one.
                self._exec_seed_failed_ms = started_ms
                return
            if exec_dev is not None and "last_executed_scene_id" in exec_dev.variables:
                self._last_exec_scene_ts = exec_dev.variables["last_executed_scene_id"].timestamp_ms
                return

    async def _read_back_binding(
        self, device_id: str, peripheral_id: str
    ) -> BrilliantDevice | None:
        if device_id == "ble_mesh" and isinstance(self._bus, _MeshSliderReadback):
            return await self._bus.get_slider_readback(peripheral_id)
        return await self._bus.get_peripheral(device_id, peripheral_id)

    async def _write_binding(
        self, device_id: str, peripheral_id: str, setting: VarSet
    ) -> WriteResult | None:
        """Return None only when mesh admission refused the write before issue."""
        if device_id != "ble_mesh":
            return await self._bus.set_variables(device_id, peripheral_id, [setting])
        ticket = AdmissionTicket()
        issued = False

        def on_issued(_: CaptureProvenance) -> None:
            nonlocal issued
            issued = True

        ticket.set_issue_callback(on_issued)
        try:
            return await self._bus.set_variables(device_id, peripheral_id, [setting], ticket=ticket)
        except WriteCancelled:
            if issued:
                raise
            return None

    async def _restore_orphaned_bindings(self, *, deferred_only: bool = False) -> None:
        """Restore original ``CapTouchSliderConfig`` for sliders removed from config."""
        for sid, orphan in list(self._orphaned_bindings.items()):
            if deferred_only and (
                orphan.config_device_id != "ble_mesh" or not orphan.mesh_deferred
            ):
                continue
            if orphan.config_device_id == "ble_mesh" and not self._is_mesh_leader():
                continue
            if orphan.mesh_deferred:
                self._orphaned_bindings[sid] = replace(orphan, mesh_deferred=False)
            try:
                result = await self._write_binding(
                    orphan.config_device_id,
                    orphan.config_peripheral_id,
                    VarSet(orphan.config_var_name, orphan.original_slider_config),
                )
            except WriteCancelled:
                continue
            except Exception:
                logger.exception("Failed to restore orphaned slider binding for %s", sid)
                continue
            if result is None:
                self._orphaned_bindings[sid] = replace(orphan, mesh_deferred=True)
                continue
            if isinstance(result, Superseded):
                continue
            try:
                verify_dev = await self._read_back_binding(
                    orphan.config_device_id, orphan.config_peripheral_id
                )
            except Exception:
                verify_dev = None
            if (
                verify_dev is None
                or orphan.config_var_name not in verify_dev.variables
                or verify_dev.variables[orphan.config_var_name].value
                != orphan.original_slider_config
            ):
                logger.warning(
                    "Orphaned slider_config restore read-back verification failed for %s on %s/%s; "
                    "retaining backup for retry",
                    sid,
                    orphan.config_device_id,
                    orphan.config_peripheral_id,
                )
                continue
            self._orphaned_bindings.pop(sid, None)
            logger.info(
                "Restored original slider_config for removed virtual slider %s on %s/%s",
                sid,
                orphan.config_device_id,
                orphan.config_peripheral_id,
            )
        self._save_state_if_changed()

    async def _sync_intensity(self, slider_id: str) -> None:
        """Reconcile a late hosted write with the latest committed position."""
        host = self._hosts.get(slider_id)
        if host is None:
            return
        state = self._states[slider_id]
        while state.mode is not SliderMode.PASSTHROUGH and self._hosts.get(slider_id) is host:
            target = state.raw_intensity
            await host.set_variable("intensity", target)
            if target == state.raw_intensity:
                return

    async def _arm_host(self, slider_id: str) -> None:
        await self._hosts[slider_id].set_variable("on", 1)
        await self._sync_intensity(slider_id)

    async def start(self) -> None:
        """Host virtual peripherals, seed scene watermark, bind sliders, and publish discovery."""
        try:
            if self._specs:
                self._register_callbacks()
                await self._seed_execution_timestamp()
            await self._restore_orphaned_bindings()

            for sid, spec in self._specs.items():
                st = self._states[sid]

                # A restored step is exact; its brightness is only 8-bit.
                stepped = st.mode is SliderMode.STEPPED
                st.set_position(spec, spec.step_raw(st.step) if stepped else st.raw_intensity)

                async def _set_variable(name: str, value: int, _sid: str = sid) -> None:
                    if name == "intensity":
                        await self._sync_intensity(_sid)
                    else:
                        await self._hosts[_sid].set_variable(name, value)

                async def _on_classified(event: VirtualSliderState, _sid: str = sid) -> None:
                    self._save_state_if_changed()
                    await self._publish_state(_sid, event=event)

                classifier = _SliderClassifier(
                    spec=spec,
                    state=st,
                    on_classified=_on_classified,
                    set_variable=_set_variable,
                    clock=self._clock,
                    sleep=self._sleep,
                )
                self._classifiers[sid] = classifier

                vspec = VirtualPeripheralSpec(
                    peripheral_id=spec.virtual_peripheral_id,
                    display_name=spec.name,
                    peripheral_type=VIRTUAL_DIMMER_PERIPHERAL_TYPE,
                    initial_variables={
                        "on": 1,
                        "dimmable": 1,
                        "intensity": st.raw_intensity,
                        "max_intensity_value": spec.max_raw,
                    },
                    settable_variables=frozenset({"on", "intensity"}),
                )

                async def _on_ext_set(
                    var_name: str, val: Any, _clf: _SliderClassifier = classifier, _sid: str = sid
                ) -> None:
                    # Firmware can replay cached values during host.start().
                    if _sid in self._hosts and self._classifiers.get(_sid) is _clf:
                        await _clf.handle_virtual_var_set(var_name, val)

                host = self._host_factory(vspec, _on_ext_set)
                await host.start()
                self._hosts[sid] = host
                if st.mode is not SliderMode.PASSTHROUGH:
                    await run_bounded(
                        self._arm_host(sid),
                        _HOSTED_WRITE_TIMEOUT_S,
                        f"first write to virtual slider {sid}",
                    )

                st.binding_ready = bool(await self._apply_slider_binding(spec, st.mode))
                self._save_state_if_changed()

                await self._publish_discovery(spec)
                await self._subscribe_commands(spec)
                await self._publish_state(sid, event=None)
        except (Exception, asyncio.CancelledError):
            # A cancelled start may have hosted a slider after the last shutdown.
            await self.shutdown()
            raise

    async def on_mesh_leadership_acquired(self) -> None:
        """Apply deferred ``ble_mesh`` slider bindings once mesh leadership is won."""
        await self._restore_orphaned_bindings()
        for sid, spec in self._specs.items():
            st = self._states[sid]
            if spec.config_device_id != "ble_mesh" and st.binding_ready:
                continue
            st.binding_ready = bool(await self._apply_slider_binding(spec, st.mode))
            await self._publish_state(sid)
        self._save_state_if_changed()

    async def reconcile_mesh_bindings(self) -> None:
        """Finish deferred mesh bindings on an existing ready shared pass."""
        if not self._is_mesh_leader():
            return
        await self._restore_orphaned_bindings(deferred_only=True)
        for sid, spec in self._specs.items():
            st = self._states[sid]
            if spec.config_device_id != "ble_mesh" or st.binding_ready or not st.mesh_deferred:
                continue
            st.binding_ready = bool(await self._apply_slider_binding(spec, st.mode))
            await self._publish_state(sid)
        self._save_state_if_changed()

    async def shutdown(self) -> None:
        """Cancel timers and shut down hosted virtual peripherals."""
        classifiers = tuple(self._classifiers.values())
        self._classifiers.clear()
        for clf in classifiers:
            await clf.shutdown()
        # Another shutdown or a late start may change the hosts during each close.
        while self._hosts:
            host = self._hosts.pop(next(iter(self._hosts)))
            try:
                await host.shutdown()
            except Exception:
                logger.exception("Error shutting down virtual peripheral host")

    # ------------------------------------------------------------------
    # Bus & MQTT Routing
    # ------------------------------------------------------------------

    async def _apply_slider_binding(
        self, spec: VirtualSliderSpec, mode: SliderMode, *, interactive: bool = False
    ) -> bool | None:
        """Back up and verify the binding. None means an interactive write was refused."""
        st = self._states[spec.slider_id]
        # Only a standing binding owns a retry, even for a same-mode request.
        if not interactive:
            st.mesh_deferred = False
        blockers = [
            orphan
            for orphan in self._orphaned_bindings.values()
            if (
                orphan.slider_id == spec.slider_id
                or (orphan.slider_id is None and st.original_slider_config is None)
                or (orphan.config_device_id, orphan.config_peripheral_id, orphan.config_var_name)
                == (spec.config_device_id, spec.config_peripheral_id, spec.config_var_name)
            )
        ]
        if blockers:
            # Finish the binding on the same pass that restores its original.
            if not interactive and spec.config_device_id == "ble_mesh":
                st.mesh_deferred = all(orphan.mesh_deferred for orphan in blockers)
            logger.warning("Deferring slider binding until pending originals are restored")
            return False
        if spec.config_device_id == "ble_mesh" and not self._is_mesh_leader():
            logger.debug(
                "Deferring ble_mesh slider_config binding for %s until mesh leader",
                spec.slider_id,
            )
            return None if interactive else False

        current_b64: str | None = None
        try:
            current_dev = await self._bus.get_peripheral(
                spec.config_device_id, spec.config_peripheral_id
            )
        except Exception:
            current_dev = None
        else:
            # During recovery the adapter can withhold the original before
            # we even reach write admission. Retry the configured backup only.
            if (
                current_dev is None
                and st.original_slider_config is None
                and not interactive
                and mode is st.mode
                and spec.config_device_id == "ble_mesh"
                and not self._mesh_native_ready()
            ):
                st.mesh_deferred = True
                return False

        if current_dev is not None and spec.config_var_name in current_dev.variables:
            current_b64 = current_dev.variables[spec.config_var_name].value

        prev_backup = st.original_slider_config
        decoded: tuple[str, str] | None = None
        if current_b64:
            decoded = decode_slider_config_target(current_b64)
            if decoded is not None:
                curr_dev_id, curr_periph_id = decoded
                if (curr_dev_id, curr_periph_id) != (
                    self._own_device_id,
                    spec.virtual_peripheral_id,
                ) and curr_periph_id != "":
                    st.original_slider_config = current_b64
                    if not self._save_state_if_changed():
                        st.original_slider_config = prev_backup
                        logger.error(
                            "Refusing to overwrite %s on %s/%s for slider %s: "
                            "failed to persist original_slider_config backup to %s",
                            spec.config_var_name,
                            spec.config_device_id,
                            spec.config_peripheral_id,
                            spec.slider_id,
                            self._state_path,
                        )
                        return False

        if mode is not SliderMode.PASSTHROUGH:
            if not st.original_slider_config:
                logger.warning(
                    "Refusing to overwrite %s on %s/%s for slider %s in virtual mode: "
                    "no original_slider_config backup and bus value could not be backed up",
                    spec.config_var_name,
                    spec.config_device_id,
                    spec.config_peripheral_id,
                    spec.slider_id,
                )
                return False
            if not self._save_state_if_changed():
                logger.error(
                    "Refusing to overwrite %s on %s/%s for slider %s: "
                    "failed to persist original_slider_config backup to %s",
                    spec.config_var_name,
                    spec.config_device_id,
                    spec.config_peripheral_id,
                    spec.slider_id,
                    self._state_path,
                )
                return False
            target_b64 = spec.virtual_slider_config_b64(self._own_device_id)
        else:
            if st.original_slider_config:
                target_b64 = st.original_slider_config
            else:
                logger.warning(
                    "Cannot switch virtual slider %s to passthrough: no original_slider_config "
                    "captured",
                    spec.slider_id,
                )
                return False

        if current_b64 is not None and current_b64 == target_b64:
            return True

        try:
            result = await self._write_binding(
                spec.config_device_id,
                spec.config_peripheral_id,
                VarSet(spec.config_var_name, target_b64),
            )
        except WriteCancelled:
            return False
        except Exception:
            logger.exception(
                "Failed to write %s on %s/%s for slider %s",
                spec.config_var_name,
                spec.config_device_id,
                spec.config_peripheral_id,
                spec.slider_id,
            )
            return False

        if result is None:
            if interactive:
                return None
            st.mesh_deferred = True
            return False
        if isinstance(result, Superseded):
            logger.warning(
                "slider_config write superseded on %s/%s for slider %s",
                spec.config_device_id,
                spec.config_peripheral_id,
                spec.slider_id,
            )
            return False

        try:
            verify_dev = await self._read_back_binding(
                spec.config_device_id, spec.config_peripheral_id
            )
        except Exception:
            verify_dev = None

        if (
            verify_dev is None
            or spec.config_var_name not in verify_dev.variables
            or verify_dev.variables[spec.config_var_name].value != target_b64
        ):
            logger.warning(
                "slider_config read-back verification failed on %s/%s for slider %s",
                spec.config_device_id,
                spec.config_peripheral_id,
                spec.slider_id,
            )
            return False

        logger.info(
            "Bound slider %s (%s/%s %s) -> mode=%s",
            spec.slider_id,
            spec.config_device_id,
            spec.config_peripheral_id,
            spec.config_var_name,
            mode.value,
        )
        return True

    async def on_bus_device_change(self, device: BrilliantDevice) -> None:
        """Inspect bus notifications for ``execution_peripheral`` scene triggers."""
        if device.peripheral_id != "execution_peripheral":
            return
        var = device.variables.get("last_executed_scene_id")
        if var is None or not var.value:
            return
        if var.timestamp_ms is None or (
            self._last_exec_scene_ts is not None and var.timestamp_ms <= self._last_exec_scene_ts
        ):
            return
        unseeded_ms = self._exec_seed_failed_ms if self._last_exec_scene_ts is None else None
        self._last_exec_scene_ts = var.timestamp_ms
        if unseeded_ms is not None and var.timestamp_ms < unseeded_ms:
            # The start could not read the last scene, and this is an old one.
            return

        scene_id = var.value
        for sid, spec in self._specs.items():
            if scene_id in (spec.scene_single_tap, spec.scene_double_tap) and scene_id:
                clf = self._classifiers.get(sid)
                if clf is not None and sid in self._hosts:
                    await clf.handle_scene_executed(scene_id)

    async def on_mqtt_command(self, topic: str, payload: str) -> None:
        """Handle inbound MQTT commands for virtual slider entities."""
        prefix = f"brilliant/{self._panel}/virtual_slider/"
        if not topic.startswith(prefix):
            return
        rest = topic[len(prefix) :]
        parts = rest.split("/")
        if len(parts) != 2:
            return
        slider_id, cmd = parts[0], parts[1]
        if slider_id not in self._specs:
            return

        if cmd == "set_mode":
            await self._handle_mode_command(slider_id, payload.strip().lower())
        elif cmd == "set_brightness":
            await self._handle_brightness_command(slider_id, payload.strip())
        elif cmd == "set_light":
            await self._handle_light_command(slider_id, payload.strip())

    async def _handle_mode_command(self, slider_id: str, mode_str: str) -> None:
        if mode_str not in _VALID_MODES:
            logger.warning("Ignoring invalid slider mode %r for %s", mode_str, slider_id)
            return
        new_mode = SliderMode(mode_str)
        st = self._states[slider_id]
        spec = self._specs[slider_id]
        applied = await self._apply_slider_binding(spec, new_mode, interactive=True)
        if not applied:
            if applied is False:
                st.binding_ready = False
            await self._publish_state(slider_id)
            return
        if st.binding_ready and st.mode is new_mode:
            await self._publish_state(slider_id)
            return
        preserve_contact = SliderMode.PASSTHROUGH not in (st.mode, new_mode)
        st.binding_ready = True
        st.mesh_deferred = False
        st.mode = new_mode
        st.set_position(spec, st.raw_intensity)
        classifier = self._classifiers.get(slider_id)
        if classifier is not None:
            classifier.cancel(preserve_contact=preserve_contact)
        # Save before the hosted write: a write that returns after the next
        # session has started must not replace a newer choice (#391).
        self._save_state_if_changed()
        host = self._hosts.get(slider_id)
        if host is not None and new_mode is not SliderMode.PASSTHROUGH:
            await host.set_variable("on", 1)
            await self._sync_intensity(slider_id)
        await self._publish_state(slider_id, event=None)

    async def _handle_brightness_command(self, slider_id: str, payload: str) -> None:
        try:
            val = round(float(payload))
        except ValueError:
            return
        await self._set_virtual_brightness(slider_id, max(1, min(255, val)), is_on=True)

    async def _handle_light_command(self, slider_id: str, payload: str) -> None:
        try:
            data = json.loads(payload)
        except ValueError:
            return
        if not isinstance(data, dict):
            return
        st = self._states[slider_id]
        is_on = st.is_on
        if "state" in data:
            is_on = str(data["state"]).upper() == "ON"
        # Without a brightness, keep the exact position: 8-bit brightness
        # cannot address every notch of a fine stepped slider.
        brightness: int | None = None
        if "brightness" in data:
            try:
                brightness = max(1, min(255, round(float(data["brightness"]))))
            except (TypeError, ValueError):
                pass
        await self._set_virtual_brightness(slider_id, brightness, is_on=is_on)

    async def _set_virtual_brightness(
        self, slider_id: str, brightness: int | None, *, is_on: bool
    ) -> None:
        spec = self._specs[slider_id]
        st = self._states[slider_id]
        st.is_on = is_on
        raw = st.raw_intensity if brightness is None else spec.brightness_to_raw(brightness)
        st.set_position(spec, raw)
        clf = self._classifiers.get(slider_id)
        if clf is not None:
            clf.cancel_intensity(new_raw=st.raw_intensity)
        self._save_state_if_changed()  # before the hosted write, as for the mode
        host = self._hosts.get(slider_id)
        if host is not None:
            await host.set_variable("on", 1)
            await self._sync_intensity(slider_id)
        await self._publish_state(slider_id, event=None)

    # ------------------------------------------------------------------
    # MQTT Discovery & State Publishing
    # ------------------------------------------------------------------

    @staticmethod
    def _peripheral_slug(slider_id: str) -> str:
        return f"virtual_slider_{slider_id}"

    def _state_topic(self, slider_id: str) -> str:
        return state_topic(self._panel, self._peripheral_slug(slider_id))

    def _event_topic(self, slider_id: str) -> str:
        return f"brilliant/{self._panel}/virtual_slider/{slider_id}/event"

    def _mode_cmd_topic(self, slider_id: str) -> str:
        return f"brilliant/{self._panel}/virtual_slider/{slider_id}/set_mode"

    def _brightness_cmd_topic(self, slider_id: str) -> str:
        return f"brilliant/{self._panel}/virtual_slider/{slider_id}/set_brightness"

    def _light_cmd_topic(self, slider_id: str) -> str:
        return f"brilliant/{self._panel}/virtual_slider/{slider_id}/set_light"

    async def _publish_retained(self, topic: str, payload: str) -> None:
        if self._owned_topics is not None:
            await self._owned_topics.async_publish(self._mqtt, topic, payload)
        else:
            await self._mqtt.publish(topic, payload, retain=True)

    async def _subscribe_commands(self, spec: VirtualSliderSpec) -> None:
        sid = spec.slider_id
        await self._mqtt.subscribe(self._mode_cmd_topic(sid))
        await self._mqtt.subscribe(self._brightness_cmd_topic(sid))
        await self._mqtt.subscribe(self._light_cmd_topic(sid))

    async def _publish_discovery(self, spec: VirtualSliderSpec) -> None:
        sid = spec.slider_id
        avail = availability_topic(self._panel)
        st_topic = self._state_topic(sid)
        availability = [
            {"topic": avail},
            {
                "topic": st_topic,
                "value_template": "{{ 'online' if value_json.binding_ready else 'offline' }}",
            },
        ]
        ev_topic = self._event_topic(sid)
        dev_block = device_block(self._panel)
        uid_base = f"brilliant_{self._panel}_vs_{sid}"

        # 1. Select entity: Mode
        select_uid = f"{uid_base}_mode"
        select_cfg = {
            "availability": availability,
            "availability_mode": "all",
            "command_topic": self._mode_cmd_topic(sid),
            "device": dev_block,
            "entity_category": "config",
            "icon": "mdi:tune-vertical",
            "name": f"{spec.name} Slider Mode",
            "options": [mode.value for mode in SliderMode],
            "state_topic": st_topic,
            "unique_id": select_uid,
            "value_template": "{{ value_json.mode }}",
        }
        await self._publish_retained(
            f"homeassistant/select/{select_uid}/config",
            json.dumps(select_cfg, sort_keys=True),
        )

        # 2. Number entity: Virtual Brightness (1-255)
        number_uid = f"{uid_base}_brightness"
        number_cfg = {
            "availability": availability,
            "availability_mode": "all",
            "command_topic": self._brightness_cmd_topic(sid),
            "device": dev_block,
            "icon": "mdi:brightness-6",
            "max": 255,
            "min": 1,
            "mode": "slider",
            "name": f"{spec.name} Virtual Slider Brightness",
            "state_topic": st_topic,
            "step": 1,
            "unique_id": number_uid,
            "value_template": "{{ value_json.brightness }}",
        }
        await self._publish_retained(
            f"homeassistant/number/{number_uid}/config",
            json.dumps(number_cfg, sort_keys=True),
        )

        # 3. Light entity: Virtual Dimmer Light (JSON schema)
        light_uid = f"{uid_base}_light"
        light_cfg = {
            "availability": availability,
            "availability_mode": "all",
            "brightness": True,
            "command_topic": self._light_cmd_topic(sid),
            "device": dev_block,
            "icon": "mdi:wall-sconce-flat",
            "name": f"{spec.name} Virtual Light",
            "schema": "json",
            "state_topic": st_topic,
            "unique_id": light_uid,
        }
        await self._publish_retained(
            f"homeassistant/light/{light_uid}/config",
            json.dumps(light_cfg, sort_keys=True),
        )

        # 4. Sensor entity: Step (1..num_steps)
        step_uid = f"{uid_base}_step"
        step_cfg = {
            "availability": availability,
            "availability_mode": "all",
            "device": dev_block,
            "icon": "mdi:stairs",
            "name": f"{spec.name} Slider Step",
            "state_topic": st_topic,
            "unique_id": step_uid,
            "value_template": "{{ value_json.step }}",
        }
        await self._publish_retained(
            f"homeassistant/sensor/{step_uid}/config",
            json.dumps(step_cfg, sort_keys=True),
        )

        # 5. Event entity: Multi-Tap & Gesture Events
        event_uid = f"{uid_base}_event"
        event_cfg = {
            "availability": availability,
            "availability_mode": "all",
            "device": dev_block,
            "event_types": [
                *_TAP_COUNT_NAMES.values(),
                "swipe_up",
                "swipe_down",
                "brightness_change",
                *(f"step_{i}" for i in range(1, spec.num_steps + 1)),
            ],
            "icon": "mdi:gesture-tap-button",
            "name": f"{spec.name} Action",
            "state_topic": ev_topic,
            "unique_id": event_uid,
        }
        await self._publish_retained(
            f"homeassistant/event/{event_uid}/config",
            json.dumps(event_cfg, sort_keys=True),
        )

    async def _publish_state(
        self, slider_id: str, *, event: VirtualSliderState | None = None
    ) -> None:
        # A mode command can arrive while publishing the retained half of this pair.
        st = replace(self._states[slider_id])
        state_payload = {
            "state": "ON" if st.is_on else "OFF",
            "brightness": st.brightness,
            "raw_intensity": st.raw_intensity,
            "step": st.step,
            "mode": st.mode.value,
            "binding_ready": st.binding_ready,
            "last_event": st.last_event,
            "event_seq": st.event_seq,
        }
        await self._publish_retained(
            self._state_topic(slider_id),
            json.dumps(state_payload, sort_keys=True),
        )
        if event is not None:
            event_payload: dict[str, str | int | None] = {
                "event_type": event.last_event,
                "brightness": event.brightness,
                "raw_intensity": event.raw_intensity,
                "step": event.step,
                "seq": st.event_seq,
            }
            if event.mode is SliderMode.GESTURE_50 and event.last_event in (
                "swipe_up",
                "swipe_down",
            ):
                event_payload["step_delta"] = 1 if event.last_event == "swipe_up" else 2
            elif event.previous_step is not None:
                event_payload["previous_step"] = event.previous_step
                event_payload["step_delta"] = event.step - event.previous_step
            await self._mqtt.publish(
                self._event_topic(slider_id),
                json.dumps(event_payload, sort_keys=True),
                retain=False,
            )


# ---------------------------------------------------------------------------
# JSON Spec Parser for VIRTUAL_SLIDERS_JSON env var
# ---------------------------------------------------------------------------

_INT_OPT_KEYS = (
    "min_raw",
    "max_raw",
    "num_steps",
    "step_delta_threshold",
    "swipe_delta_threshold",
)


def parse_virtual_slider_specs(raw_json: str, own_device_id: str = "") -> list[VirtualSliderSpec]:
    """Parse ``VIRTUAL_SLIDERS_JSON`` into a list of :class:`VirtualSliderSpec` objects."""
    if not raw_json or not raw_json.strip():
        return []
    data = json.loads(raw_json)
    if not isinstance(data, list):
        raise ValueError("VIRTUAL_SLIDERS_JSON must be a JSON list of slider objects")
    specs: list[VirtualSliderSpec] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError("Each entry in VIRTUAL_SLIDERS_JSON must be an object")
        slider_id = str(item["slider_id"]).strip()
        name = str(item.get("name", slider_id)).strip()
        if not slider_id:
            raise ValueError("slider_id must not be empty")
        default_mode = SliderMode(str(item.get("default_mode", "virtual")).lower())
        scene_single = str(item.get("scene_single_tap", ""))
        scene_double = str(item.get("scene_double_tap", ""))
        load_periph = str(item.get("load_peripheral_id", ""))
        opt_kwargs: dict[str, Any] = {k: int(item[k]) for k in _INT_OPT_KEYS if k in item}
        if "tap_window_s" in item:
            opt_kwargs["tap_window_s"] = float(item["tap_window_s"])
        if "settle_window_s" in item:
            opt_kwargs["settle_window_s"] = float(item["settle_window_s"])

        if "switch_id" in item:
            specs.append(
                VirtualSliderSpec.for_ble_switch(
                    slider_id=slider_id,
                    name=name,
                    switch_id=str(item["switch_id"]),
                    load_peripheral_id=load_periph,
                    default_mode=default_mode,
                    scene_single_tap=scene_single,
                    scene_double_tap=scene_double,
                    **opt_kwargs,
                )
            )
        elif "slider_index" in item:
            panel_dev = str(item.get("panel_device_id") or own_device_id)
            specs.append(
                VirtualSliderSpec.for_panel_slider(
                    slider_id=slider_id,
                    name=name,
                    panel_device_id=panel_dev,
                    slider_index=int(item["slider_index"]),
                    load_device_id=str(item.get("load_device_id", "")),
                    load_peripheral_id=load_periph,
                    default_mode=default_mode,
                    scene_single_tap=scene_single,
                    scene_double_tap=scene_double,
                    **opt_kwargs,
                )
            )
        else:
            specs.append(
                VirtualSliderSpec(
                    slider_id=slider_id,
                    name=name,
                    config_device_id=str(item["config_device_id"]),
                    config_peripheral_id=str(item["config_peripheral_id"]),
                    config_var_name=str(item.get("config_var_name", "slider_config")),
                    load_device_id=str(item.get("load_device_id", "")),
                    load_peripheral_id=load_periph,
                    default_mode=default_mode,
                    scene_single_tap=scene_single,
                    scene_double_tap=scene_double,
                    **opt_kwargs,
                )
            )
    _validate_spec_ownership(specs)
    return specs


def _read_persisted_state_dict(state_path: Path | None) -> dict[str, Any] | None:
    if state_path is None or not state_path.exists():
        return None
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return data if isinstance(data, dict) else None


def _valid_persisted_state(data: Any) -> bool:
    """Validate every recovery row before anything can replace or retire it."""
    valid_rows = isinstance(data, dict) and all(
        isinstance(entry, dict)
        and "original_slider_config" in entry
        and (
            entry["original_slider_config"] is not None
            or (entry.get("orphaned") is not True and entry.get("mode") in _VALID_MODES)
        )
        and (
            entry.get("orphaned") is not True
            or entry.get("slider_id") is None
            or (isinstance(entry.get("slider_id"), str) and bool(entry["slider_id"]))
        )
        and (
            entry["original_slider_config"] is None
            or (
                isinstance(entry["original_slider_config"], str)
                and decode_slider_config_target(entry["original_slider_config"]) is not None
            )
        )
        and all(
            isinstance(entry.get(key), str) and entry[key]
            for key in ("config_device_id", "config_peripheral_id", "config_var_name")
        )
        for entry in data.values()
    )
    if not valid_rows:
        return False
    targets = {
        (row["config_device_id"], row["config_peripheral_id"], row["config_var_name"])
        for row in data.values()
        if row["original_slider_config"] is not None
    }
    return len(targets) == sum(row["original_slider_config"] is not None for row in data.values())


def has_persisted_slider_backups(state_path: Path | None) -> bool:
    """Return True if *state_path* exists and contains at least one backed-up slider binding."""
    data = _read_persisted_state_dict(state_path)
    if data is None:
        return False
    for entry in data.values():
        if not isinstance(entry, dict):
            continue
        orig_cfg = entry.get("original_slider_config")
        if (
            isinstance(orig_cfg, str)
            and orig_cfg
            and entry.get("config_device_id")
            and entry.get("config_peripheral_id")
            and entry.get("config_var_name")
        ):
            return True
    return False


async def restore_all_persisted_slider_bindings(
    state_path: Path,
    *,
    bus: BusClient | None = None,
    is_mesh_leader: Callable[[], bool] = lambda: True,
) -> bool:
    """Restore all persisted ``original_slider_config`` entries in *state_path* to the bus.

    Used during integration uninstall or when all virtual sliders are removed.
    """
    if not await asyncio.to_thread(state_path.exists):
        return True
    data = _read_persisted_state_dict(state_path)
    if not _valid_persisted_state(data):
        return False
    assert data is not None
    if not any(entry["original_slider_config"] is not None for entry in data.values()):
        return True

    own_bus = False
    if bus is None:
        from brilliant_mqtt.bus import RpcBusAdapter

        adapter = RpcBusAdapter()
        await adapter.start()
        bus = adapter
        own_bus = True

    try:
        all_restored = True
        changed = False
        for sid, entry in list(data.items()):
            if not isinstance(entry, dict):
                continue
            orig_cfg = entry.get("original_slider_config")
            cfg_dev = str(entry.get("config_device_id", ""))
            cfg_periph = str(entry.get("config_peripheral_id", ""))
            cfg_var = str(entry.get("config_var_name", ""))
            if orig_cfg is None:
                continue
            if (
                not isinstance(orig_cfg, str)
                or not orig_cfg
                or not (cfg_dev and cfg_periph and cfg_var)
            ):
                all_restored = False
                continue
            if cfg_dev == "ble_mesh" and not is_mesh_leader():
                all_restored = False
                continue
            try:
                result = await bus.set_variables(
                    cfg_dev,
                    cfg_periph,
                    [VarSet(cfg_var, orig_cfg)],
                )
            except WriteCancelled:
                all_restored = False
                continue
            except Exception:
                logger.exception("Failed to restore slider binding for %s", sid)
                all_restored = False
                continue
            if isinstance(result, Superseded):
                all_restored = False
                continue
            try:
                verify_dev = await bus.get_peripheral(cfg_dev, cfg_periph)
            except Exception:
                verify_dev = None
            if (
                verify_dev is None
                or cfg_var not in verify_dev.variables
                or verify_dev.variables[cfg_var].value != orig_cfg
            ):
                logger.warning(
                    "Slider binding restore read-back verification failed for %s on %s/%s",
                    sid,
                    cfg_dev,
                    cfg_periph,
                )
                all_restored = False
                continue
            data.pop(sid, None)
            changed = True

        if changed:
            try:
                atomic_write_json(state_path, data)
            except Exception:
                logger.warning("Failed to update %s after slider restore", state_path)
        return all_restored
    finally:
        if own_bus:
            await bus.shutdown()
