"""Unit tests for the Virtual HMI / Detached Slider Controller."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import time
import types
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from brilliant_mqtt import bus as bus_module
from brilliant_mqtt import virtual_sliders as virtual_sliders_module
from brilliant_mqtt.bus import HostedVirtualPeripheralAdapter
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import atomic_write_json
from brilliant_mqtt.model import BrilliantDevice, DeviceKind, Variable
from brilliant_mqtt.protocols import (
    VirtualPeripheralHostProtocol,
    VirtualPeripheralSpec,
)
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.virtual_sliders import (
    SliderMode,
    VirtualSliderController,
    VirtualSliderSpec,
    brightness_to_raw,
    decode_slider_config_target,
    encode_slider_config,
    has_persisted_slider_backups,
    parse_virtual_slider_specs,
    raw_to_brightness,
    restore_all_persisted_slider_bindings,
)
from brilliant_mqtt.write_admission import AdmissionTicket, WriteClass
from tests.fakes import FakeBus, FakeClock, FakeMqtt, FakeSleeper, _settle, finishes
from tools.brilliant_vc.slider_binding import decode_slider_config as vc_decode_slider_config

PANEL_DEV_ID = "019c7b7d-36df-4fe9-a49e-48e05136f5a4"

# Real hardware-captured CapTouchSliderConfig TBinaryProtocol payloads from a physical
# Brilliant 2-slider panel (device_config_peripheral type=19, slider_config:0 & slider_config:1):
REAL_PANEL_SLIDER_CONFIG_0_B64 = (
    "CAABAAAAAAsAAgAAAApodWVfYnJpZGdlCwADAAAAGTAwMTc4OEZGRkUyQ0E0ODJfZ3JvdXBf"
    "ODMIAAYAAAAADAAHDwABDAAAAAELAAEAAAAKaHVlX2JyaWRnZQsAAgAAABkwMDE3ODhGRkZF"
    "MkNBNDgyX2dyb3VwXzgzAAAA"
)
REAL_PANEL_SLIDER_CONFIG_1_B64 = (
    "CAABAAAAAQsAAgAAAApodWVfYnJpZGdlCwADAAAAGTAwMTc4OEZGRkUyQ0E0ODJfZ3JvdXBf"
    "OTIIAAYAAAAADAAHDwABDAAAAAELAAEAAAAKaHVlX2JyaWRnZQsAAgAAABkwMDE3ODhGRkZF"
    "MkNBNDgyX2dyb3VwXzkyAAAA"
)


class FakeVirtualPeripheralHost(VirtualPeripheralHostProtocol):
    """In-memory fake for VirtualPeripheralHostProtocol."""

    def __init__(
        self,
        spec: VirtualPeripheralSpec,
        on_external_set: Any,
    ) -> None:
        self.spec = spec
        self.on_external_set = on_external_set
        self.started = False
        self.stopped = False
        self.variables: dict[str, Any] = dict(spec.initial_variables)

    async def start(self) -> None:
        self.started = True

    async def set_variable(self, name: str, value: Any) -> None:
        self.variables[name] = value

    async def shutdown(self) -> None:
        self.stopped = True

    async def simulate_bus_write(self, var_name: str, value: Any) -> None:
        self.variables[var_name] = value
        await self.on_external_set(var_name, value)


class _ConfigurableFakeBus(FakeBus):
    """FakeBus that reflects set_variables onto in-memory devices when reflect_writes is True."""

    def __init__(self, devices: list[BrilliantDevice] | None = None) -> None:
        super().__init__(devices or [])
        self.reflect_writes: bool = True

    async def set_variables(
        self,
        device_id: str,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        write_class: WriteClass = WriteClass.INTERACTIVE_FIFO,
        ticket: AdmissionTicket | None = None,
    ) -> str:
        res = await super().set_variables(
            device_id, peripheral_id, sets, write_class=write_class, ticket=ticket
        )
        if self.reflect_writes:
            for d in self._devices:
                if d.device_id == device_id and d.peripheral_id == peripheral_id:
                    for vs in sets:
                        d.variables[vs.name] = Variable(vs.name, vs.value)
        return res


class TestSliderConfigThrift:
    def test_encode_decode_roundtrip_panel_load_and_vc_crosscheck(self) -> None:
        b64 = encode_slider_config(
            PANEL_DEV_ID,
            "vs_dimmer_living_left",
            slider_index=2,
            double_tap_scene_id="scene-double-123",
        )
        assert b64 != ""
        decoded = decode_slider_config_target(b64)
        assert decoded == (PANEL_DEV_ID, "vs_dimmer_living_left")

        # Cross-check against tools/brilliant_vc/slider_binding.py TBinaryProtocol decoder
        vc_binding = vc_decode_slider_config(b64)
        assert vc_binding.slider_index == 2
        assert vc_binding.device_id == PANEL_DEV_ID
        assert vc_binding.peripheral_id == "vs_dimmer_living_left"
        assert vc_binding.action == 0

    def test_encode_decode_roundtrip_ble_mesh_load(self) -> None:
        b64 = encode_slider_config("ble_mesh", "018691f172bc00060153fd53c15b8c3d")
        decoded = decode_slider_config_target(b64)
        assert decoded == ("ble_mesh", "018691f172bc00060153fd53c15b8c3d")
        vc_binding = vc_decode_slider_config(b64)
        assert vc_binding.slider_index == 0
        assert vc_binding.device_id == "ble_mesh"
        assert vc_binding.peripheral_id == "018691f172bc00060153fd53c15b8c3d"

    def test_empty_or_malformed_returns_empty_and_none(self) -> None:
        assert encode_slider_config("", "") == ""
        assert decode_slider_config_target("") is None
        assert decode_slider_config_target("not-valid-base64!!!") is None
        # Protobuf-formatted bytes must be rejected by the Thrift decoder
        assert decode_slider_config_target("CgYKAWEKAmI=") is None

    def test_real_hardware_captured_slider_configs_decode_and_roundtrip_exact(self) -> None:
        assert decode_slider_config_target(REAL_PANEL_SLIDER_CONFIG_0_B64) == (
            "hue_bridge",
            "001788FFFE2CA482_group_83",
        )
        assert decode_slider_config_target(REAL_PANEL_SLIDER_CONFIG_1_B64) == (
            "hue_bridge",
            "001788FFFE2CA482_group_92",
        )
        vc0 = vc_decode_slider_config(REAL_PANEL_SLIDER_CONFIG_0_B64)
        assert (vc0.slider_index, vc0.device_id, vc0.peripheral_id, vc0.action) == (
            0,
            "hue_bridge",
            "001788FFFE2CA482_group_83",
            0,
        )
        vc1 = vc_decode_slider_config(REAL_PANEL_SLIDER_CONFIG_1_B64)
        assert (vc1.slider_index, vc1.device_id, vc1.peripheral_id, vc1.action) == (
            1,
            "hue_bridge",
            "001788FFFE2CA482_group_92",
            0,
        )
        # Re-encoding produces the exact byte-for-byte base64 payload captured from hardware
        assert (
            encode_slider_config("hue_bridge", "001788FFFE2CA482_group_83", slider_index=0)
            == REAL_PANEL_SLIDER_CONFIG_0_B64
        )
        assert (
            encode_slider_config("hue_bridge", "001788FFFE2CA482_group_92", slider_index=1)
            == REAL_PANEL_SLIDER_CONFIG_1_B64
        )


class TestVirtualSliderSpec:
    def test_ble_switch_spec_builders(self) -> None:
        spec = VirtualSliderSpec.for_ble_switch(
            slider_id="half_bath",
            name="Half Bath",
            switch_id="018691f172bc00060153fd53c15b8c3d",
            load_peripheral_id="018691f172bc00060153fd53c15b8c3d",
            scene_single_tap="scene-1",
            scene_double_tap="scene-2",
        )
        assert spec.config_device_id == "ble_mesh"
        assert spec.config_peripheral_id == "switch_config:018691f172bc00060153fd53c15b8c3d"
        assert spec.config_var_name == "slider_config"
        assert spec.virtual_peripheral_id == "vs_dimmer_half_bath"

        virt_b64 = spec.virtual_slider_config_b64(PANEL_DEV_ID)
        assert decode_slider_config_target(virt_b64) == (PANEL_DEV_ID, "vs_dimmer_half_bath")

        pass_b64 = spec.passthrough_slider_config_b64()
        assert decode_slider_config_target(pass_b64) == (
            "ble_mesh",
            "018691f172bc00060153fd53c15b8c3d",
        )

    def test_panel_slider_spec_builders(self) -> None:
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
            load_peripheral_id="gangbox_peripheral_0",
        )
        assert spec.config_device_id == PANEL_DEV_ID
        assert spec.config_peripheral_id == "faceplate_peripheral"
        assert spec.config_var_name == "slider_config:0"

    def test_panel_slider_invalid_index_raises(self) -> None:
        with pytest.raises(ValueError, match="slider_index"):
            VirtualSliderSpec.for_panel_slider(
                slider_id="bad",
                name="Bad",
                panel_device_id=PANEL_DEV_ID,
                slider_index=4,
            )

    def test_brightness_scaling_roundtrip(self) -> None:
        assert raw_to_brightness(100) == 1
        assert raw_to_brightness(1000) == 255
        assert raw_to_brightness(550) == 128
        assert brightness_to_raw(1) == 100
        assert brightness_to_raw(255) == 1000

    def test_parse_virtual_slider_specs_json(self) -> None:
        raw = json.dumps(
            [
                {
                    "slider_id": "half_bath",
                    "name": "Half Bath",
                    "switch_id": "018691f172bc00060153fd53c15b8c3d",
                    "load_peripheral_id": "018691f172bc00060153fd53c15b8c3d",
                    "scene_single_tap": "s1",
                    "scene_double_tap": "s2",
                    "num_steps": 5,
                },
                {
                    "slider_id": "living_left",
                    "name": "Living Room Left",
                    "slider_index": 0,
                    "load_peripheral_id": "gangbox_peripheral_0",
                },
            ]
        )
        specs = parse_virtual_slider_specs(raw, own_device_id=PANEL_DEV_ID)
        assert len(specs) == 2
        assert specs[0].slider_id == "half_bath"
        assert specs[1].config_device_id == PANEL_DEV_ID
        assert specs[1].config_var_name == "slider_config:0"


class TestHostedVirtualPeripheralAdapterContract:
    @pytest.mark.parametrize("rooms", [(), ("room-1",)])
    @pytest.mark.parametrize("failure", [None, OSError, asyncio.CancelledError])
    async def test_adapter_follows_panel_hosting_contract_and_deletes_on_shutdown(
        self,
        monkeypatch: pytest.MonkeyPatch,
        rooms: tuple[str, ...],
        failure: type[BaseException] | None,
    ) -> None:
        deleted_calls: list[tuple[Any, str, int]] = []
        shutdown_called = False
        internal_updates: list[tuple[str, Any, bool]] = []

        class FakeVariableSpec:
            def __init__(
                self,
                vtype: type,
                settable: bool,
                default_value: Any = None,
                push_func: Any = None,
            ) -> None:
                self.vtype = vtype
                self.settable = settable
                self.default_value = default_value
                self.push_func = push_func

        class FakePeripheral:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            def _set_value_internal(self, name: str, value: Any, notify: bool = True) -> None:
                internal_updates.append((name, value, notify))

        class FakeHostedStartableSpec:
            def __init__(self, sid: str, cfg: Any, extra: dict[str, Any]) -> None:
                self.sid = sid
                self.cfg = cfg
                self.extra = extra

        class FakePeripheralConfig:
            def __init__(self, sid: str, cls: Any) -> None:
                self.sid = sid
                self.cls = cls

        class FakePeripheralHost:
            def __init__(
                self,
                *,
                loop: Any,
                startable_id: str,
                startables_to_host: list[FakeHostedStartableSpec],
                parallel_registration_limit: int,
                raise_errors_for_lost_user_configured_data: bool,
                message_bus_address_override: Any,
            ) -> None:
                self.startable_id = startable_id
                self.startables_to_host = startables_to_host
                self.parallel_registration_limit = parallel_registration_limit

            async def start(self) -> None:
                spec_item = self.startables_to_host[0]
                instance = spec_item.cfg.cls()
                # Verify _my_variables is a callable method, not a property!
                assert callable(instance._my_variables)
                vars_map = instance._my_variables()
                assert "on" in vars_map
                assert "intensity" in vars_map
                assert instance.name == "vs_dimmer_test"
                assert instance.peripheral_type == 1
                if rooms:
                    assert vars_map["room_assignment"].default_value.room_ids == list(rooms)
                if failure:
                    raise failure()

            async def shutdown(self) -> None:
                nonlocal shutdown_called
                shutdown_called = True

        class FakeConditionalPeripheralHost:
            def delete_peripheral(self, name: str, deletion_time_ms: int) -> None:
                deleted_calls.append((self, name, deletion_time_ms))

        # Register fake firmware modules in sys.modules
        mod_periph = types.ModuleType("peripherals.lib.peripheral_service.peripheral")
        mod_periph.__dict__["Peripheral"] = FakePeripheral
        mod_periph.__dict__["VariableSpec"] = FakeVariableSpec

        mod_startable = types.ModuleType("lib.startables.startable")
        mod_startable.__dict__["HostedStartableSpec"] = FakeHostedStartableSpec

        mod_phost = types.ModuleType("peripherals.lib.peripheral_service.peripheral_host")
        mod_phost.__dict__["PeripheralConfig"] = FakePeripheralConfig
        mod_phost.__dict__["PeripheralHost"] = FakePeripheralHost

        mod_chost = types.ModuleType(
            "peripherals.lib.peripheral_service.conditional_peripheral_host"
        )
        mod_chost.__dict__["ConditionalPeripheralHost"] = FakeConditionalPeripheralHost
        mod_room = types.ModuleType("thrift_types.configuration.ttypes")
        mod_room.__dict__["RoomAssignment"] = types.SimpleNamespace

        for name, mod in (
            ("thrift_types.configuration.ttypes", mod_room),
            ("lib", types.ModuleType("lib")),
            ("lib.startables", types.ModuleType("lib.startables")),
            ("lib.startables.startable", mod_startable),
            ("peripherals", types.ModuleType("peripherals")),
            ("peripherals.lib", types.ModuleType("peripherals.lib")),
            (
                "peripherals.lib.peripheral_service",
                types.ModuleType("peripherals.lib.peripheral_service"),
            ),
            ("peripherals.lib.peripheral_service.peripheral", mod_periph),
            ("peripherals.lib.peripheral_service.peripheral_host", mod_phost),
            (
                "peripherals.lib.peripheral_service.conditional_peripheral_host",
                mod_chost,
            ),
        ):
            monkeypatch.setitem(sys.modules, name, mod)

        vspec = VirtualPeripheralSpec(
            peripheral_id="vs_dimmer_test",
            display_name="Test Dimmer",
            peripheral_type=1,
            initial_variables={"on": 1, "intensity": 1000},
            settable_variables=frozenset({"on", "intensity"}),
            room_ids=rooms,
        )

        async def _noop(k: str, v: Any) -> None:
            pass

        adapter = HostedVirtualPeripheralAdapter(vspec, _noop)
        if failure:
            with pytest.raises(failure):
                await adapter.start()
            assert shutdown_called
        else:
            await adapter.start()
            await adapter.set_variable("intensity", 550)
            assert internal_updates == [("intensity", 550, True)]

        await adapter.shutdown()
        assert len(deleted_calls) == 1
        assert deleted_calls[0][1] == "vs_dimmer_test"
        assert shutdown_called is True


class TestVirtualSliderController:
    async def test_startup_backs_up_original_slider_config_and_restores_on_passthrough(
        self, tmp_path: Path
    ) -> None:
        """Even without load_peripheral_id configured, original_slider_config is
        backed up from the bus before VIRTUAL binding and restored on PASSTHROUGH."""
        original_b64 = encode_slider_config(PANEL_DEV_ID, "gangbox_peripheral_0")
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={"slider_config:0": Variable("slider_config:0", original_b64)},
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        hosts: dict[str, FakeVirtualPeripheralHost] = {}

        def make_host(vspec: VirtualPeripheralSpec, cb: Any) -> VirtualPeripheralHostProtocol:
            h = FakeVirtualPeripheralHost(vspec, cb)
            hosts[vspec.peripheral_id] = h
            return h

        # Notice load_peripheral_id is omitted (""): passthrough relies on backed-up original!
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
            tap_window_s=0.05,
        )
        state_file = tmp_path / "vs_state.json"
        ledger = RetainedTopicLedger("living_room", tmp_path / "owned-topics.json")
        await ledger.async_load()

        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=make_host,
            state_path=state_file,
            owned_topics=ledger,
        )
        await ctrl.start()

        # Verify lossless push registration
        assert bus.change_callback_modes == [False]  # coalesce_pushes=False

        # Verify original_slider_config was captured and persisted
        assert ctrl.state_for("living_left").original_slider_config == original_b64
        saved_disk = json.loads(state_file.read_text(encoding="utf-8"))
        assert saved_disk["living_left"]["original_slider_config"] == original_b64

        # Verify 4-part state topic and canonical device block ("model": "Control")
        state_topic = "brilliant/living_room/virtual_slider_living_left/state"
        assert state_topic in ledger.topics
        light_cfg_pub = next(
            p
            for p in mqtt.published
            if p[0] == "homeassistant/light/brilliant_living_room_vs_living_left_light/config"
        )
        light_cfg = json.loads(light_cfg_pub[1])
        assert light_cfg["device"]["model"] == "Control"
        assert light_cfg["state_topic"] == state_topic

        # Switch to passthrough -> restores original_b64!
        bus.commands.clear()
        await ctrl.on_mqtt_command(
            "brilliant/living_room/virtual_slider/living_left/set_mode",
            "passthrough",
        )
        assert ctrl.state_for("living_left").mode is SliderMode.PASSTHROUGH
        assert len(bus.commands) == 1
        assert bus.commands[0] == (
            PANEL_DEV_ID,
            "faceplate_peripheral",
            [VarSet("slider_config:0", original_b64)],
        )
        await ctrl.shutdown()

    async def test_failed_or_superseded_bus_write_does_not_mutate_mode(
        self, tmp_path: Path
    ) -> None:
        original_b64 = encode_slider_config(PANEL_DEV_ID, "gangbox_peripheral_0")
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={"slider_config:0": Variable("slider_config:0", original_b64)},
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
        )
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=tmp_path / "vs_state.json",
        )
        await ctrl.start()
        assert ctrl.state_for("living_left").mode is SliderMode.VIRTUAL

        # Now make read-back verification fail (bus ignores the write)
        bus.reflect_writes = False
        await ctrl.on_mqtt_command(
            "brilliant/living_room/virtual_slider/living_left/set_mode",
            "passthrough",
        )
        # Mode must remain VIRTUAL because the bus write verification failed!
        assert ctrl.state_for("living_left").mode is SliderMode.VIRTUAL

        # Also test bus RPC exception
        bus.set_variables_error = RuntimeError("rpc timeout")
        await ctrl.on_mqtt_command(
            "brilliant/living_room/virtual_slider/living_left/set_mode",
            "passthrough",
        )
        assert ctrl.state_for("living_left").mode is SliderMode.VIRTUAL
        await ctrl.shutdown()

    async def test_refuses_to_overwrite_slider_config_when_unparseable_and_unbacked_up(
        self, tmp_path: Path
    ) -> None:
        """Fail closed: if original_slider_config is not backed up and the current
        bus value cannot be decoded as valid Thrift CapTouchSliderConfig, do not overwrite."""
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={"slider_config:0": Variable("slider_config:0", "CgYKAWEKAmI=")},
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
            load_peripheral_id="gangbox_peripheral_0",
        )
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=tmp_path / "vs_state.json",
        )
        await ctrl.start()
        # Must NOT have issued any set_variables call when slider_config:0 is not valid Thrift
        assert bus.commands == []
        assert ctrl.state_for("living_left").original_slider_config is None
        await ctrl.shutdown()

    async def test_mesh_leader_gating_and_orphaned_slider_restore(self, tmp_path: Path) -> None:
        orig_mesh_b64 = encode_slider_config("ble_mesh", "018691f172bc00060153fd53c15b8c3d")
        sw_cfg = BrilliantDevice(
            device_id="ble_mesh",
            peripheral_id="switch_config:018691f172bc00060153fd53c15b8c3d",
            name="Switch Config",
            kind=DeviceKind.UNKNOWN,
            variables={"slider_config": Variable("slider_config", orig_mesh_b64)},
        )
        bus = _ConfigurableFakeBus([sw_cfg])
        mqtt = FakeMqtt()
        is_leader = False

        spec = VirtualSliderSpec.for_ble_switch(
            slider_id="half_bath",
            name="Half Bath",
            switch_id="018691f172bc00060153fd53c15b8c3d",
        )
        state_file = tmp_path / "vs_state.json"
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=state_file,
            is_mesh_leader=lambda: is_leader,
        )
        await ctrl.start()
        # Not mesh leader yet -> zero bus writes to ble_mesh!
        assert bus.commands == []

        # Acquire mesh leadership -> binds ble_mesh slider and saves original_slider_config
        is_leader = True
        await ctrl.on_mesh_leadership_acquired()
        assert len(bus.commands) == 1
        assert ctrl.state_for("half_bath").original_slider_config == orig_mesh_b64
        await ctrl.shutdown()

        # Now start a new controller with empty specs (slider removed from config) ->
        # restores orig_mesh_b64 onto the bus!
        bus.commands.clear()
        ctrl2 = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=state_file,
            is_mesh_leader=lambda: True,
        )
        await ctrl2.start()
        assert bus.commands == [
            (
                "ble_mesh",
                "switch_config:018691f172bc00060153fd53c15b8c3d",
                [VarSet("slider_config", orig_mesh_b64)],
            )
        ]
        await ctrl2.shutdown()

    @pytest.mark.parametrize("other_device_ms", [None, 100])
    @pytest.mark.parametrize("panel_time_s", [0.1, 0.9, 5.0])  # behind, right, ahead
    async def test_failed_scene_seed_does_not_replay_an_old_tap(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        other_device_ms: int | None,
        panel_time_s: float,
    ) -> None:
        monkeypatch.setattr(time, "time", lambda: panel_time_s)

        def executed(timestamp_ms: int) -> BrilliantDevice:
            scene = Variable("last_executed_scene_id", "scene-1tap", timestamp_ms=timestamp_ms)
            return BrilliantDevice(
                device_id=PANEL_DEV_ID,
                peripheral_id="execution_peripheral",
                name="Execution",
                kind=DeviceKind.UNKNOWN,
                variables={"last_executed_scene_id": scene},
            )

        class SilentSeedBus(_ConfigurableFakeBus):
            async def get_peripheral(
                self, device_id: str, peripheral_id: str
            ) -> BrilliantDevice | None:
                if peripheral_id == "execution_peripheral":
                    if device_id == PANEL_DEV_ID or other_device_ms is None:
                        raise TimeoutError
                    return executed(other_device_ms)
                return await super().get_peripheral(device_id, peripheral_id)

        mqtt = FakeMqtt()
        sleeper = FakeSleeper()
        ctrl = VirtualSliderController(
            bus=SilentSeedBus([executed(500)]),
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[
                VirtualSliderSpec.for_ble_switch(
                    slider_id="half_bath",
                    name="Half Bath",
                    switch_id="018691f172bc00060153fd53c15b8c3d",
                    load_peripheral_id="018691f172bc00060153fd53c15b8c3d",
                    scene_single_tap="scene-1tap",
                    tap_window_s=0.05,
                    settle_window_s=0.05,
                )
            ],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=tmp_path / "sliders.json",
            clock=FakeClock(),
            sleep=sleeper,
        )
        await ctrl.start()
        mqtt.published.clear()

        # The first push may repeat an old tap, so it never counts.
        await ctrl.on_bus_device_change(executed(500))
        await sleeper.release_all()
        assert [p for p in mqtt.published if p[0].endswith("/event")] == []

        await ctrl.on_bus_device_change(executed(1000))
        await sleeper.release_all()
        assert len([p for p in mqtt.published if p[0].endswith("/event")]) == 1
        await ctrl.shutdown()

    async def test_startup_seeds_scene_timestamp_and_classifies_multi_tap_and_swipes(
        self, tmp_path: Path
    ) -> None:
        exec_dev_initial = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="execution_peripheral",
            name="Execution",
            kind=DeviceKind.UNKNOWN,
            variables={
                "last_executed_scene_id": Variable(
                    "last_executed_scene_id", "scene-1tap", timestamp_ms=500
                )
            },
        )
        bus = _ConfigurableFakeBus([exec_dev_initial])
        mqtt = FakeMqtt()
        hosts: dict[str, FakeVirtualPeripheralHost] = {}

        def make_host(vspec: VirtualPeripheralSpec, cb: Any) -> VirtualPeripheralHostProtocol:
            h = FakeVirtualPeripheralHost(vspec, cb)
            hosts[vspec.peripheral_id] = h
            return h

        spec = VirtualSliderSpec.for_ble_switch(
            slider_id="half_bath",
            name="Half Bath",
            switch_id="018691f172bc00060153fd53c15b8c3d",
            load_peripheral_id="018691f172bc00060153fd53c15b8c3d",
            scene_single_tap="scene-1tap",
            scene_double_tap="scene-2tap",
            tap_window_s=0.05,
            settle_window_s=0.05,
        )
        clock = FakeClock()
        sleeper = FakeSleeper()
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=make_host,
            state_path=tmp_path / "vs_state.json",
            clock=clock,
            sleep=sleeper,
        )
        await ctrl.start()
        mqtt.published.clear()

        # Replaying timestamp_ms=500 or timestamp_ms=None must be ignored!
        await ctrl.on_bus_device_change(exec_dev_initial)
        await ctrl.on_bus_device_change(
            BrilliantDevice(
                device_id=PANEL_DEV_ID,
                peripheral_id="execution_peripheral",
                name="Execution",
                kind=DeviceKind.UNKNOWN,
                variables={
                    "last_executed_scene_id": Variable(
                        "last_executed_scene_id", "scene-2tap", timestamp_ms=499
                    )
                },
            )
        )
        await ctrl.on_bus_device_change(exec_dev_initial)
        await ctrl.on_bus_device_change(
            BrilliantDevice(
                device_id=PANEL_DEV_ID,
                peripheral_id="execution_peripheral",
                name="Execution",
                kind=DeviceKind.UNKNOWN,
                variables={
                    "last_executed_scene_id": Variable(
                        "last_executed_scene_id", "scene-1tap", timestamp_ms=None
                    )
                },
            )
        )
        await sleeper.release_all()
        assert [p for p in mqtt.published if p[0].endswith("/event")] == []

        # Triple tap: double_tap (ts=1000) + single_tap (ts=1150)
        await ctrl.on_bus_device_change(
            BrilliantDevice(
                device_id=PANEL_DEV_ID,
                peripheral_id="execution_peripheral",
                name="Execution",
                kind=DeviceKind.UNKNOWN,
                variables={
                    "last_executed_scene_id": Variable(
                        "last_executed_scene_id", "scene-2tap", timestamp_ms=1000
                    )
                },
            )
        )
        await ctrl.on_bus_device_change(
            BrilliantDevice(
                device_id=PANEL_DEV_ID,
                peripheral_id="execution_peripheral",
                name="Execution",
                kind=DeviceKind.UNKNOWN,
                variables={
                    "last_executed_scene_id": Variable(
                        "last_executed_scene_id", "scene-1tap", timestamp_ms=1150
                    )
                },
            )
        )
        await sleeper.release_all()

        ev_pubs = [
            p
            for p in mqtt.published
            if p[0] == "brilliant/living_room/virtual_slider/half_bath/event"
        ]
        assert len(ev_pubs) == 1
        assert json.loads(ev_pubs[0][1])["event_type"] == "triple_tap"

        # Simulate multi-tick finger drag down on virtual peripheral (540 -> 480 -> 540 -> 280):
        # Must pause and wait for settle_window_s before locking in a single event!
        mqtt.published.clear()
        host = hosts["vs_dimmer_half_bath"]
        await host.simulate_bus_write("intensity", 540)
        await host.simulate_bus_write("intensity", 480)
        await host.simulate_bus_write("intensity", 540)
        await host.simulate_bus_write("intensity", 280)
        assert [
            p
            for p in mqtt.published
            if p[0] == "brilliant/living_room/virtual_slider/half_bath/event"
        ] == []
        await sleeper.release_all()
        ev_pubs = [
            p
            for p in mqtt.published
            if p[0] == "brilliant/living_room/virtual_slider/half_bath/event"
        ]
        assert len(ev_pubs) == 1
        ev_data = json.loads(ev_pubs[0][1])
        assert ev_data["event_type"] == "swipe_down"
        assert ev_data["step"] == 1
        await ctrl.shutdown()

    async def test_backup_write_failure_refuses_to_overwrite_bus_slider_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """If atomic_write_json raises (e.g. disk full), _apply_slider_binding must not
        overwrite slider_config on the bus without a durable backup."""
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={
                "slider_config:0": Variable("slider_config:0", REAL_PANEL_SLIDER_CONFIG_0_B64)
            },
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
        )

        def fail_write(_path: Path, _data: Any) -> None:
            raise OSError("No space left on device")

        monkeypatch.setattr(virtual_sliders_module, "atomic_write_json", fail_write)

        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=tmp_path / "vs_state.json",
        )
        await ctrl.start()
        assert bus.commands == []
        assert ctrl.state_for("living_left").original_slider_config is None
        assert faceplate.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
        await ctrl.shutdown()

    async def test_unbound_slider_never_synthesizes_original_slider_config(
        self, tmp_path: Path
    ) -> None:
        """An unbound slider (slider_config == '') must not have a synthesized fallback
        stored as original_slider_config."""
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={"slider_config:0": Variable("slider_config:0", "")},
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
            load_peripheral_id="gangbox_peripheral_0",
        )
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=tmp_path / "vs_state.json",
        )
        await ctrl.start()
        assert bus.commands == []
        assert ctrl.state_for("living_left").original_slider_config is None
        await ctrl.shutdown()

    async def test_turning_feature_off_and_uninstall_restore_persisted_bindings(
        self, tmp_path: Path
    ) -> None:
        """Clearing VIRTUAL_SLIDERS_JSON (specs=[]) or running uninstall restore must
        restore persisted backups and verify read-back before removing them."""
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={
                "slider_config:0": Variable("slider_config:0", REAL_PANEL_SLIDER_CONFIG_0_B64),
                "slider_config:1": Variable("slider_config:1", REAL_PANEL_SLIDER_CONFIG_1_B64),
            },
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        state_file = tmp_path / "virtual-sliders.json"
        specs = [
            VirtualSliderSpec.for_panel_slider(
                slider_id="left",
                name="Left",
                panel_device_id=PANEL_DEV_ID,
                slider_index=0,
            ),
            VirtualSliderSpec.for_panel_slider(
                slider_id="right",
                name="Right",
                panel_device_id=PANEL_DEV_ID,
                slider_index=1,
            ),
        ]
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=specs,
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=state_file,
        )
        await ctrl.start()
        assert has_persisted_slider_backups(state_file) is True
        assert faceplate.variables["slider_config:0"].value != REAL_PANEL_SLIDER_CONFIG_0_B64
        assert faceplate.variables["slider_config:1"].value != REAL_PANEL_SLIDER_CONFIG_1_B64
        await ctrl.shutdown()

        # If read-back verification fails on orphan restore, backup must be retained!
        bus.reflect_writes = False
        ctrl_fail = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[],
            host_factory=lambda vspec, cb: FakeVirtualPeripheralHost(vspec, cb),
            state_path=state_file,
        )
        await ctrl_fail.start()
        assert has_persisted_slider_backups(state_file) is True
        await ctrl_fail.shutdown()

        # Now allow writes to reflect and run uninstall restore helper
        bus.reflect_writes = True
        restored = await restore_all_persisted_slider_bindings(state_file, bus=bus)
        assert restored is True
        assert faceplate.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
        assert faceplate.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64
        assert has_persisted_slider_backups(state_file) is False

    async def test_ha_command_during_settle_window_cancels_timer_without_bogus_gesture_event(
        self, tmp_path: Path
    ) -> None:
        """An inbound HA brightness command arriving during a touch settle window must
        cancel the pending settle timer and not emit a bogus gesture event."""
        faceplate = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="Faceplate",
            kind=DeviceKind.UNKNOWN,
            variables={
                "slider_config:0": Variable("slider_config:0", REAL_PANEL_SLIDER_CONFIG_0_B64)
            },
        )
        bus = _ConfigurableFakeBus([faceplate])
        mqtt = FakeMqtt()
        hosts: dict[str, FakeVirtualPeripheralHost] = {}

        def make_host(vspec: VirtualPeripheralSpec, cb: Any) -> VirtualPeripheralHostProtocol:
            h = FakeVirtualPeripheralHost(vspec, cb)
            hosts[vspec.peripheral_id] = h
            return h

        spec = VirtualSliderSpec.for_panel_slider(
            slider_id="living_left",
            name="Living Room Left",
            panel_device_id=PANEL_DEV_ID,
            slider_index=0,
            settle_window_s=0.85,
        )
        clock = FakeClock()
        sleeper = FakeSleeper()
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=[spec],
            host_factory=make_host,
            state_path=tmp_path / "vs_state.json",
            clock=clock,
            sleep=sleeper,
        )
        await ctrl.start()
        mqtt.published.clear()

        # Start a touch update that arms the 0.85s settle timer
        host = hosts["vs_dimmer_living_left"]
        await host.simulate_bus_write("intensity", 900)
        await _settle()
        assert len(sleeper.requested) == 1

        # Before the settle timer fires, an HA command sets brightness to 10
        await ctrl.on_mqtt_command(
            "brilliant/living_room/virtual_slider/living_left/set_brightness",
            "10",
        )
        await sleeper.release_all()

        # No gesture event should have been emitted, and brightness must remain 10!
        ev_pubs = [
            p
            for p in mqtt.published
            if p[0] == "brilliant/living_room/virtual_slider/living_left/event"
        ]
        assert ev_pubs == []
        assert ctrl.state_for("living_left").brightness == 10
        await ctrl.shutdown()

    async def test_partial_startup_failure_shuts_down_already_started_hosts(
        self, tmp_path: Path
    ) -> None:
        """If starting a later slider fails, already-started PeripheralHosts must be shut down."""
        bus = _ConfigurableFakeBus([])
        mqtt = FakeMqtt()
        created_hosts: list[FakeVirtualPeripheralHost] = []

        def make_host(vspec: VirtualPeripheralSpec, cb: Any) -> VirtualPeripheralHostProtocol:
            h = FakeVirtualPeripheralHost(vspec, cb)
            if len(created_hosts) == 1:

                async def fail_start() -> None:
                    raise RuntimeError("second host failed to start")

                h.start = fail_start  # type: ignore[method-assign]
            created_hosts.append(h)
            return h

        specs = [
            VirtualSliderSpec.for_panel_slider(
                slider_id="s0",
                name="S0",
                panel_device_id=PANEL_DEV_ID,
                slider_index=0,
            ),
            VirtualSliderSpec.for_panel_slider(
                slider_id="s1",
                name="S1",
                panel_device_id=PANEL_DEV_ID,
                slider_index=1,
            ),
        ]
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=mqtt,
            panel="living_room",
            own_device_id=PANEL_DEV_ID,
            specs=specs,
            host_factory=make_host,
            state_path=tmp_path / "vs_state.json",
        )
        with pytest.raises(RuntimeError, match="second host failed to start"):
            await ctrl.start()
        assert len(created_hosts) == 2
        assert created_hosts[0].started is True
        assert created_hosts[0].stopped is True


@pytest.mark.parametrize("restore_succeeds", [True, False])
async def test_retarget_preserves_exact_old_target_until_verified_restore(
    tmp_path: Path, restore_succeeds: bool
) -> None:
    originals = [REAL_PANEL_SLIDER_CONFIG_0_B64, REAL_PANEL_SLIDER_CONFIG_1_B64]
    faceplate = BrilliantDevice(
        device_id=PANEL_DEV_ID,
        peripheral_id="faceplate_peripheral",
        name="Faceplate",
        kind=DeviceKind.UNKNOWN,
        variables={
            f"slider_config:{i}": Variable(f"slider_config:{i}", v) for i, v in enumerate(originals)
        },
    )
    bus = _ConfigurableFakeBus([faceplate])
    state_file = tmp_path / "virtual-sliders.json"

    async def start(index: int) -> VirtualSliderController:
        ctrl = VirtualSliderController(
            bus=bus,
            mqtt=FakeMqtt(),
            panel="test",
            own_device_id=PANEL_DEV_ID,
            specs=[
                VirtualSliderSpec.for_panel_slider(
                    slider_id="same",
                    name="Same",
                    panel_device_id=PANEL_DEV_ID,
                    slider_index=index,
                )
            ],
            host_factory=FakeVirtualPeripheralHost,
            state_path=state_file,
        )
        await ctrl.start()
        return ctrl

    ctrl = await start(0)
    await ctrl.shutdown()
    bus.reflect_writes = restore_succeeds
    ctrl = await start(1)
    await ctrl.shutdown()
    saved = json.loads(state_file.read_text())
    if restore_succeeds:
        assert saved["same"]["original_slider_config"] == originals[1]
        assert faceplate.variables["slider_config:0"].value == originals[0]
        assert len(saved) == 1
    else:
        assert saved["same"]["original_slider_config"] is None
        assert faceplate.variables["slider_config:1"].value == originals[1]
        old_rows = [row for row in saved.values() if row["config_var_name"] == "slider_config:0"]
        assert len(old_rows) == 1
        assert old_rows[0]["original_slider_config"] == originals[0]
        # Reload while restoration still fails: neither backup may be overwritten.
        ctrl = await start(1)
        await ctrl.shutdown()
        assert json.loads(state_file.read_text()) == saved
    bus.reflect_writes = True
    assert await restore_all_persisted_slider_bindings(state_file, bus=bus)
    for i, original in enumerate(originals):
        assert faceplate.variables[f"slider_config:{i}"].value == original


@pytest.mark.parametrize(
    "contents", ["broken json", "[]", '{"same": {"original_slider_config": "exact"}}']
)
async def test_uninstall_restore_rejects_unreadable_or_incomplete_backups(
    tmp_path: Path, contents: str
) -> None:
    state_file = tmp_path / "virtual-sliders.json"
    state_file.write_text(contents)
    assert not await restore_all_persisted_slider_bindings(state_file, bus=_ConfigurableFakeBus([]))
    assert state_file.read_text() == contents


class _RecoveryRig:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.face = BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="faceplate_peripheral",
            name="face",
            kind=DeviceKind.UNKNOWN,
            variables={
                "slider_config:0": Variable("slider_config:0", REAL_PANEL_SLIDER_CONFIG_0_B64),
                "slider_config:1": Variable("slider_config:1", REAL_PANEL_SLIDER_CONFIG_1_B64),
            },
        )
        self.bus = _ConfigurableFakeBus([self.face])
        self.mqtt = FakeMqtt()

    def controller(
        self, *pairs: tuple[str, int], default_mode: str = "virtual"
    ) -> VirtualSliderController:
        specs = parse_virtual_slider_specs(
            json.dumps(
                [
                    {
                        "slider_id": sid,
                        "slider_index": index,
                        "load_peripheral_id": "fallback",
                        "default_mode": default_mode,
                    }
                    for sid, index in pairs
                ]
            ),
            PANEL_DEV_ID,
        )
        return VirtualSliderController(
            self.bus, self.mqtt, "test", PANEL_DEV_ID, specs, FakeVirtualPeripheralHost, self.path
        )

    async def run(self, *pairs: tuple[str, int]) -> VirtualSliderController:
        ctrl = self.controller(*pairs)
        await ctrl.start()
        await ctrl.shutdown()
        return ctrl


@pytest.mark.parametrize("mode", list(SliderMode))
async def test_rollback_compatible_modes_with_missing_slider_backup(
    tmp_path: Path, mode: SliderMode
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    del rig.face.variables["slider_config:1"]
    pairs = (("A", 0), ("B", 1))
    ctrl = rig.controller(*pairs, default_mode=mode.value)
    await ctrl.start()
    await ctrl.shutdown()

    data = json.loads(rig.path.read_text())
    assert data["A"]["original_slider_config"] == REAL_PANEL_SLIDER_CONFIG_0_B64
    assert data["B"]["original_slider_config"] is None
    # One unrecognized mode on an unbound row breaks recovery for the entire old agent.
    legacy_mode = "passthrough" if mode is SliderMode.PASSTHROUGH else "virtual"
    assert [data[sid]["mode"] for sid in ("A", "B")] == [legacy_mode, legacy_mode]
    restarted = rig.controller(*pairs)
    assert all(restarted.state_for(sid).mode is mode for sid in ("A", "B"))
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64


async def test_retarget_passthrough_read_failure_cannot_synthesize_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    ctrl = await rig.run(("A", 0))
    await ctrl._handle_mode_command("A", "passthrough")
    read = rig.bus.get_peripheral
    reads = 0

    async def fail_destination(device_id: str, peripheral_id: str) -> BrilliantDevice | None:
        nonlocal reads
        if peripheral_id == "faceplate_peripheral":
            reads += 1
            if reads == 2:
                raise OSError("destination unavailable")
        return await read(device_id, peripheral_id)

    with monkeypatch.context() as patcher:
        patcher.setattr(rig.bus, "get_peripheral", fail_destination)
        ctrl = await rig.run(("A", 1))
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64
    assert not ctrl.state_for("A").binding_ready
    assert json.loads(rig.path.read_text())["A"]["original_slider_config"] is None
    await rig.run(("A", 1))
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64


async def test_duplicate_target_rejected_before_ledger_or_physical_mutation(tmp_path: Path) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0), ("B", 1))
    saved = rig.path.read_text()
    commands = list(rig.bus.commands)
    with pytest.raises(ValueError, match="unique"):
        rig.controller(("A", 1), ("B", 1))
    duplicate = VirtualSliderSpec.for_panel_slider("A", "A", PANEL_DEV_ID, slider_index=1)
    with pytest.raises(ValueError, match="unique"):
        VirtualSliderController(
            rig.bus,
            rig.mqtt,
            "test",
            PANEL_DEV_ID,
            [duplicate, duplicate],
            FakeVirtualPeripheralHost,
            rig.path,
        )
    assert rig.path.read_text() == saved
    assert rig.bus.commands == commands
    data = json.loads(saved)
    data["A"]["config_var_name"] = data["B"]["config_var_name"]
    rig.path.write_text(json.dumps(data))
    conflicted = rig.path.read_text()
    assert not await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    with pytest.raises(ValueError, match="Invalid"):
        rig.controller(("A", 1))
    assert rig.path.read_text() == conflicted
    assert rig.bus.commands == commands


async def test_transient_load_error_preserves_prior_exact_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0))
    saved = rig.path.read_text()
    commands = list(rig.bus.commands)
    read = Path.read_text

    def fail_read(path: Path, *args: Any, **kwargs: Any) -> str:
        if path == rig.path:
            raise OSError("transient EIO")
        return read(path, *args, **kwargs)

    with monkeypatch.context() as patcher:
        patcher.setattr(Path, "read_text", fail_read)
        with pytest.raises(ValueError, match="safely load"):
            rig.controller(("A", 1))
    assert rig.path.read_text() == saved
    assert rig.bus.commands == commands
    await rig.run(("A", 1))
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)


@pytest.mark.parametrize(
    "bad_row",
    [
        REAL_PANEL_SLIDER_CONFIG_0_B64,
        {"config_var_name": "slider_config:0"},
        {"original_slider_config": REAL_PANEL_SLIDER_CONFIG_0_B64, "config_device_id": "panel"},
        {
            "original_slider_config": None,
            "config_device_id": 7,
            "config_peripheral_id": "faceplate_peripheral",
            "config_var_name": "slider_config:0",
        },
    ],
)
async def test_invalid_ledger_cannot_be_replaced_or_declared_restored(
    tmp_path: Path, bad_row: Any
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    rig.path.write_text(json.dumps({"A": bad_row}))
    saved = rig.path.read_text()
    with pytest.raises(ValueError, match="Invalid"):
        rig.controller(("A", 1))
    assert not await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.path.read_text() == saved
    assert not rig.bus.commands


@pytest.mark.parametrize("fault", ["write", "superseded", "cancel", "readback", "disk"])
async def test_unresolved_retarget_defers_live_new_target_and_survives_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    import asyncio

    from brilliant_mqtt.write_admission import Superseded

    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0))
    ctrl = rig.controller(("A", 1))
    write = rig.bus.set_variables
    atomic = atomic_write_json

    async def fail_old_target(device_id: str, peripheral_id: str, sets: list[VarSet]) -> Any:
        if sets[0].name == "slider_config:0":
            if fault == "write":
                raise OSError("old target offline")
            if fault == "superseded":
                return Superseded()
            if fault == "cancel":
                raise asyncio.CancelledError()
            if fault == "readback":
                return None
        return await write(device_id, peripheral_id, sets)

    def fail_disk(path: Path, data: Any) -> None:
        if fault == "disk":
            raise OSError("disk full")
        atomic(path, data)

    with monkeypatch.context() as patcher:
        patcher.setattr(rig.bus, "set_variables", fail_old_target)
        patcher.setattr(virtual_sliders_module, "atomic_write_json", fail_disk)
        if fault == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await ctrl.start()
        else:
            await ctrl.start()
        await ctrl.shutdown()
    assert REAL_PANEL_SLIDER_CONFIG_0_B64 in rig.path.read_text()
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64
    assert not ctrl.state_for("A").binding_ready
    if fault not in ("cancel",):
        messages = [
            json.loads(payload)
            for topic, payload, _ in rig.mqtt.published
            if topic == "brilliant/test/virtual_slider_A/state"
        ]
        assert messages[-1]["binding_ready"] is False
        discovery = [
            json.loads(payload)
            for topic, payload, _ in rig.mqtt.published
            if topic.startswith("homeassistant/")
        ]
        assert all(row["availability_mode"] == "all" for row in discovery)
    await rig.run(("A", 1))
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64


async def test_explicit_null_valid_rows_need_no_bus(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from brilliant_mqtt.bus import RpcBusAdapter

    rig = _RecoveryRig(tmp_path / "state.json")
    rig.path.write_text(
        json.dumps(
            {
                "A": {
                    "mode": "virtual",
                    "original_slider_config": None,
                    "config_device_id": PANEL_DEV_ID,
                    "config_peripheral_id": "faceplate_peripheral",
                    "config_var_name": "slider_config:0",
                }
            }
        )
    )

    async def unexpected_start(self: Any) -> None:
        raise AssertionError("no bus needed for a valid ledger with no originals")

    monkeypatch.setattr(RpcBusAdapter, "start", unexpected_start)
    assert await restore_all_persisted_slider_bindings(rig.path)


async def test_returning_to_pending_old_target_keeps_one_recoverable_owner(tmp_path: Path) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    ctrl = await rig.run(("A", 0))
    await ctrl._handle_mode_command("A", "passthrough")
    # Leave a virtual old endpoint with a persisted passthrough desire.
    rig.face.variables["slider_config:0"] = Variable(
        "slider_config:0", encode_slider_config(PANEL_DEV_ID, "vs_dimmer_A")
    )
    rig.bus.reflect_writes = False
    await rig.run(("A", 1))
    await rig.run(("A", 0))
    await rig.run(("A", 0))
    data = json.loads(rig.path.read_text())
    assert len(data) == 2
    assert data["A"]["mode"] == "passthrough"
    assert data["A"]["original_slider_config"] is None
    assert data["orphan:A"]["original_slider_config"] == REAL_PANEL_SLIDER_CONFIG_0_B64
    rig.bus.reflect_writes = True
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64


@pytest.mark.parametrize("legacy", [False, True])
async def test_recovery_row_cannot_be_adopted_by_a_future_logical_id(
    tmp_path: Path, legacy: bool
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0))
    rig.bus.reflect_writes = False
    await rig.run(("A", 1))
    data = json.loads(rig.path.read_text())
    assert data["orphan:A"]["orphaned"] is True
    if legacy:
        del data["orphan:A"]["orphaned"]
        del data["orphan:A"]["slider_id"]
        rig.path.write_text(json.dumps(data))
    rig.bus.reflect_writes = True
    await rig.run(("A", 1), ("orphan:A", 0))
    assert REAL_PANEL_SLIDER_CONFIG_0_B64 in rig.path.read_text()
    assert await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64


async def test_unrelated_recovery_cannot_block_healthy_slider_passthrough(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0), ("B", 1))
    write = rig.bus.set_variables

    async def fail_only_old(device_id: str, peripheral_id: str, sets: list[VarSet]) -> Any:
        if sets[0].name == "slider_config:0":
            raise OSError("only old A offline")
        return await write(device_id, peripheral_id, sets)

    with monkeypatch.context() as patcher:
        patcher.setattr(rig.bus, "set_variables", fail_only_old)
        ctrl = await rig.run(("B", 1))
        assert ctrl.state_for("B").binding_ready
        await ctrl._handle_mode_command("B", "passthrough")
    assert ctrl.state_for("B").mode == SliderMode.PASSTHROUGH
    assert ctrl.state_for("B").binding_ready
    assert rig.face.variables["slider_config:1"].value == REAL_PANEL_SLIDER_CONFIG_1_B64
    assert REAL_PANEL_SLIDER_CONFIG_0_B64 in rig.path.read_text()


async def test_truncated_original_cannot_be_written_or_retired(tmp_path: Path) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0))
    data = json.loads(rig.path.read_text())
    data["A"]["original_slider_config"] = REAL_PANEL_SLIDER_CONFIG_0_B64[:-12]
    rig.path.write_text(json.dumps(data))
    saved = rig.path.read_text()
    commands = list(rig.bus.commands)
    with pytest.raises(ValueError, match="Invalid"):
        rig.controller(("A", 1))
    assert not await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    assert rig.path.read_text() == saved
    assert rig.bus.commands == commands


@pytest.mark.parametrize("mode", [SliderMode.VIRTUAL, SliderMode.PASSTHROUGH])
async def test_missing_durable_state_path_cannot_admit_a_physical_binding(
    tmp_path: Path, mode: SliderMode
) -> None:
    rig = _RecoveryRig(tmp_path / "unused")
    spec = VirtualSliderSpec.for_panel_slider(
        "A",
        "A",
        PANEL_DEV_ID,
        slider_index=0,
        default_mode=mode,
    )
    ctrl = VirtualSliderController(
        rig.bus,
        rig.mqtt,
        "test",
        PANEL_DEV_ID,
        [spec],
        FakeVirtualPeripheralHost,
        state_path=None,
    )
    await ctrl.start()
    assert not rig.bus.commands
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
    assert not ctrl.state_for("A").binding_ready
    await ctrl.shutdown()


async def test_typed_recovery_row_requires_a_valid_original(tmp_path: Path) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    await rig.run(("A", 0))
    rig.bus.reflect_writes = False
    await rig.run(("A", 1))
    data = json.loads(rig.path.read_text())
    data["orphan:A"]["original_slider_config"] = None
    rig.path.write_text(json.dumps(data))
    saved = rig.path.read_text()
    commands = list(rig.bus.commands)
    assert not await restore_all_persisted_slider_bindings(rig.path, bus=rig.bus)
    with pytest.raises(ValueError, match="Invalid"):
        rig.controller(("A", 1))
    assert rig.path.read_text() == saved
    assert rig.bus.commands == commands


class _InputRig(_RecoveryRig):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.clock = FakeClock()
        self.sleep = FakeSleeper()
        self.host: FakeVirtualPeripheralHost

    def make_host(self, spec: VirtualPeripheralSpec, cb: Any) -> FakeVirtualPeripheralHost:
        self.host = FakeVirtualPeripheralHost(spec, cb)
        return self.host

    async def start(self, mode: str = "virtual", num_steps: int = 6) -> VirtualSliderController:
        specs = parse_virtual_slider_specs(
            json.dumps(
                [
                    {
                        "slider_id": "fan",
                        "slider_index": 0,
                        "num_steps": num_steps,
                        "default_mode": mode,
                    }
                ]
            ),
            PANEL_DEV_ID,
        )
        ctrl = VirtualSliderController(
            self.bus,
            self.mqtt,
            "test",
            PANEL_DEV_ID,
            specs,
            self.make_host,
            self.path,
            clock=self.clock,
            sleep=self.sleep,
        )
        await ctrl.start()
        return ctrl

    def events(self) -> list[dict[str, Any]]:
        return [
            json.loads(p)
            for t, p, retained in self.mqtt.published
            if t.endswith("/event") and not retained
        ]


_INPUT_TOPIC = "brilliant/test/virtual_slider/fan/"


async def test_same_mode_feedback_keeps_taps_and_pending_gesture(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    await rig.host.simulate_bus_write("on", 0)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "gesture_50")
    await rig.host.simulate_bus_write("on", 1)
    await rig.sleep.release_all()
    await rig.host.simulate_bus_write("intensity", 900)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "gesture_50")
    await rig.sleep.release_all()
    assert [event["event_type"] for event in rig.events()] == ["double_tap", "swipe_up"]
    assert rig.host.variables["intensity"] == 500
    await ctrl.shutdown()


async def test_virtual_mode_change_preserves_bottom_contact_guard(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    await rig.host.simulate_bus_write("intensity", 190)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "stepped")
    await rig.host.simulate_bus_write("on", 0)
    await rig.host.simulate_bus_write("on", 1)
    await rig.sleep.release_all()
    assert [event["event_type"] for event in rig.events()] == ["step_1"]
    assert rig.host.variables["intensity"] == 100
    assert ctrl.state_for("fan").is_on
    await ctrl.shutdown()


@pytest.mark.parametrize(
    ("variable", "first", "second", "expected"),
    [
        ("on", 0, 1, ["single_tap", "single_tap"]),
        ("intensity", 110, 910, ["swipe_down", "swipe_up"]),
    ],
)
async def test_new_input_does_not_cancel_classified_event_in_flight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    variable: str,
    first: int,
    second: int,
    expected: list[str],
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    release = asyncio.Event()
    publish = rig.mqtt.publish

    async def block_first(topic: str, payload: str, retain: bool = False) -> None:
        await publish(topic, payload, retain)
        if retain and json.loads(payload)["event_seq"] == 1:
            await release.wait()

    monkeypatch.setattr(rig.mqtt, "publish", block_first)
    await rig.host.simulate_bus_write(variable, first)
    await rig.sleep.release_all()
    assert ctrl.state_for("fan").event_seq == 1 and not rig.events()
    rig.clock.advance(1)
    await rig.host.simulate_bus_write(variable, second)
    release.set()
    await rig.sleep.release_all()
    assert [event["event_type"] for event in rig.events()] == expected
    assert [event["seq"] for event in rig.events()] == [1, 2]
    await ctrl.shutdown()


async def test_new_input_during_spring_back_write_keeps_classified_swipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    entered = asyncio.Event()
    release = asyncio.Event()
    set_variable = rig.host.set_variable

    async def block_spring_back(name: str, value: Any) -> None:
        if name == "intensity" and not release.is_set():
            entered.set()
            await release.wait()
        await set_variable(name, value)

    monkeypatch.setattr(rig.host, "set_variable", block_spring_back)
    await rig.host.simulate_bus_write("intensity", 110)
    settled = asyncio.ensure_future(rig.sleep.release_all())
    await asyncio.wait_for(entered.wait(), timeout=2)
    rig.clock.advance(1)
    await rig.host.simulate_bus_write("intensity", 910)
    release.set()
    await settled
    await rig.sleep.release_all()
    assert [event["event_type"] for event in rig.events()] == ["swipe_down", "swipe_up"]
    assert rig.host.variables["intensity"] == 500
    await ctrl.shutdown()


@pytest.mark.parametrize(
    ("initial", "raw", "command", "value", "position"),
    [
        ("gesture_50", 110, "set_mode", "stepped", 460),
        ("stepped", 260, "set_mode", "gesture_50", 500),
        ("stepped", 260, "set_brightness", "255", 1000),
    ],
)
async def test_feedback_during_snap_preserves_event_and_latest_position(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    initial: str,
    raw: int,
    command: str,
    value: str,
    position: int,
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start(initial)
    rig.bus.commands.clear()
    entered = asyncio.Event()
    release = asyncio.Event()
    set_variable = rig.host.set_variable

    async def block_spring_back(name: str, value: Any) -> None:
        if name == "intensity" and not entered.is_set():
            entered.set()
            await release.wait()
        await set_variable(name, value)

    monkeypatch.setattr(rig.host, "set_variable", block_spring_back)
    await rig.host.simulate_bus_write("intensity", raw)
    settled = asyncio.ensure_future(rig.sleep.release_all())
    await asyncio.wait_for(entered.wait(), timeout=2)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + command, value)
    release.set()
    await settled
    await rig.sleep.release_all()
    (event,) = rig.events()
    if initial == "gesture_50":
        assert event["event_type"] == "swipe_down"
        assert event["step_delta"] == 2
        assert event["raw_intensity"] == 500
    else:
        assert event["event_type"] == "step_2"
        assert event["step"] == 2
        assert event["raw_intensity"] == 280
    assert event["brightness"] == raw_to_brightness(event["raw_intensity"])
    state = ctrl.state_for("fan")
    assert state.mode.value == (value if command == "set_mode" else initial)
    retained = json.loads(rig.mqtt.published[-2][1])
    assert retained["raw_intensity"] == state.raw_intensity == position
    assert retained["event_seq"] == event["seq"] == 1
    assert rig.host.variables["intensity"] == position
    assert not rig.bus.commands
    await ctrl.shutdown()


@pytest.mark.parametrize("during_rearm", ["passthrough", "upstroke", "feedback"])
async def test_native_bottom_rearm_cannot_override_newer_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, during_rearm: str
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    entered = asyncio.Event()
    release = asyncio.Event()
    variables: dict[str, Any] = {}

    class Peripheral:
        async def _set_value_internal(self, name: str, value: int, *, notify: bool) -> None:
            assert notify
            if name == "on" and not release.is_set() and not entered.is_set():
                entered.set()
                await release.wait()

    module = types.ModuleType("peripherals.lib.peripheral_service.peripheral")
    module.__dict__["Peripheral"] = Peripheral
    module.__dict__["VariableSpec"] = lambda *args, **kwargs: types.SimpleNamespace(**kwargs)
    monkeypatch.setitem(sys.modules, module.__name__, module)

    class NativeHost(HostedVirtualPeripheralAdapter):
        async def start(self) -> None:
            instance = self._build_peripheral_class()()
            specs = instance._my_variables()
            assert await specs["on"].push_func(0)
            assert await specs["intensity"].push_func(920)
            variables.update(specs)

    monkeypatch.setattr(rig, "make_host", NativeHost)
    release.set()
    ctrl = await rig.start("stepped")
    release.clear()
    await rig.sleep.release_all()
    assert not rig.events()
    rig.bus.commands.clear()
    assert await variables["intensity"].push_func(260)
    bottom = asyncio.create_task(variables["on"].push_func(0))
    await asyncio.wait_for(entered.wait(), timeout=2)
    await rig.sleep.release_all()
    assert not rig.events()
    if during_rearm == "passthrough":
        await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "passthrough")
    elif during_rearm == "upstroke":
        assert await variables["on"].push_func(1)
        assert await variables["intensity"].push_func(820)
    else:
        await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_brightness", "204")
    release.set()
    assert await bottom
    await rig.sleep.release_all()
    expected = ["step_5"] if during_rearm == "upstroke" else []
    assert [event["event_type"] for event in rig.events()] == expected
    assert ctrl.state_for("fan").is_on
    if during_rearm == "passthrough":
        original = VarSet("slider_config:0", REAL_PANEL_SLIDER_CONFIG_0_B64)
        assert rig.bus.commands == [(PANEL_DEV_ID, "faceplate_peripheral", [original])]
    else:
        assert ctrl.state_for("fan").raw_intensity == 820
        assert not rig.bus.commands
    await ctrl.shutdown()


async def test_shutdown_joins_in_flight_spring_back_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    stopped = asyncio.Event()

    async def block(topic: str, payload: str, retain: bool = False) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    monkeypatch.setattr(rig.mqtt, "publish", block)
    await rig.host.simulate_bus_write("intensity", 880)
    await rig.sleep.release_all()
    assert rig.host.variables["intensity"] == 500
    await ctrl.shutdown()
    assert stopped.is_set()


async def _ignore_cancellation_until(release: asyncio.Event) -> None:
    while not release.is_set():
        with contextlib.suppress(asyncio.CancelledError):
            await release.wait()


async def test_hosted_device_that_never_closes_does_not_block_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#391: the session must end and the unfinished close fences the next start."""
    monkeypatch.setattr(bus_module, "_HOSTED_CLOSE_TIMEOUT_S", 0.05)
    release = asyncio.Event()

    async def ignore(_name: str, _value: Any) -> None:
        pass

    adapter = HostedVirtualPeripheralAdapter(
        VirtualPeripheralSpec("vs_test", "Test", 27, {"on": 1}, frozenset({"on"})), ignore
    )
    adapter._host = types.SimpleNamespace(shutdown=lambda: _ignore_cancellation_until(release))
    try:
        with pytest.raises(TimeoutError, match="vs_test did not finish in time"):
            await finishes(adapter.shutdown())
        with pytest.raises(bus_module.BusStartFencedError):
            bus_module.RpcBusAdapter()._begin_session()
    finally:
        release.set()
        await _settle()
    bus_module.RpcBusAdapter()._begin_session()


def _install_hosting_modules(
    monkeypatch: pytest.MonkeyPatch, host_start: Callable[[], Awaitable[None]], log: list[str]
) -> None:
    """Fake only the panel-library names HostedVirtualPeripheralAdapter imports."""

    class Host:
        def __init__(self, **_kwargs: Any) -> None:
            log.append("create")

        async def start(self) -> None:
            await host_start()
            log.append("started")

        async def shutdown(self) -> None:
            log.append("closed")

    class ConditionalHost:
        def delete_peripheral(self, name: str, _deletion_time_ms: int) -> None:
            log.append(f"deleted {name}")

    service = "peripherals.lib.peripheral_service"
    for name, attributes in (
        ("lib.startables.startable", {"HostedStartableSpec": lambda *args: args}),
        (f"{service}.peripheral", {"Peripheral": object, "VariableSpec": lambda *args: args}),
        (
            f"{service}.peripheral_host",
            {"PeripheralConfig": lambda *args: args, "PeripheralHost": Host},
        ),
        (
            f"{service}.conditional_peripheral_host",
            {"ConditionalPeripheralHost": ConditionalHost},
        ),
    ):
        parts = name.split(".")
        for end in range(1, len(parts)):
            package = ".".join(parts[:end])
            monkeypatch.setitem(sys.modules, package, types.ModuleType(package))
        module = types.ModuleType(name)
        module.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, module)


async def test_hosted_start_that_never_finishes_is_given_up_and_closed_when_late(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#391: a late start must not leave its device behind for the next session."""
    monkeypatch.setattr(bus_module, "_HOSTED_START_TIMEOUT_S", 0.05)
    release = asyncio.Event()
    log: list[str] = []
    _install_hosting_modules(monkeypatch, lambda: _ignore_cancellation_until(release), log)

    async def ignore(_name: str, _value: Any) -> None:
        pass

    adapter = HostedVirtualPeripheralAdapter(
        VirtualPeripheralSpec("vs_test", "Test", 27, {"on": 1}, frozenset({"on"})), ignore
    )
    try:
        with pytest.raises(TimeoutError, match="vs_test did not finish in time"):
            await finishes(adapter.start())
        assert log == ["create", "deleted vs_test", "closed"]
        with pytest.raises(bus_module.BusStartFencedError):
            bus_module.RpcBusAdapter()._begin_session()
    finally:
        release.set()
        await _settle(10)
    assert log[3:] == ["started", "deleted vs_test", "closed"]
    bus_module.RpcBusAdapter()._begin_session()


async def test_first_hosted_write_that_never_finishes_does_not_block_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(virtual_sliders_module, "_HOSTED_WRITE_TIMEOUT_S", 0.05)
    release = asyncio.Event()
    hosts: list[FakeVirtualPeripheralHost] = []

    class StuckHost(FakeVirtualPeripheralHost):
        async def start(self) -> None:
            hosts.append(self)

        async def set_variable(self, name: str, value: Any) -> None:
            await _ignore_cancellation_until(release)

    rig = _RecoveryRig(tmp_path / "state.json")
    ctrl = rig.controller(("left", 0), ("right", 1))
    ctrl._host_factory = StuckHost
    try:
        with pytest.raises(TimeoutError, match="did not finish in time"):
            await finishes(ctrl.start())
    finally:
        release.set()
        await _settle(10)
    # The late write must not carry on with the start: no second device, no binding.
    assert [host.stopped for host in hosts] == [True]
    assert not rig.bus.commands


@pytest.mark.parametrize(
    ("command", "payload", "key", "value"),
    [
        ("set_mode", "stepped", "virtual_mode", "stepped"),
        ("set_brightness", "77", "brightness", 77),
    ],
)
async def test_choice_is_saved_before_its_hosted_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    payload: str,
    key: str,
    value: str | int,
) -> None:
    """#391: a stuck command keeps its choice and cannot undo a newer one later."""
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50" if command == "set_mode" else "virtual")
    release = asyncio.Event()

    async def stuck(_name: str, _value: Any) -> None:
        await release.wait()

    monkeypatch.setattr(rig.host, "set_variable", stuck)
    pending = asyncio.create_task(ctrl.on_mqtt_command(_INPUT_TOPIC + command, payload))
    await _settle(10)
    try:
        assert json.loads(rig.path.read_text())["fan"][key] == value
        await ctrl.shutdown()
        newer = _InputRig(rig.path)
        newer_ctrl = await newer.start()
        await newer_ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "passthrough")
        saved = rig.path.read_text()
    finally:
        release.set()
        await pending
    assert rig.path.read_text() == saved
    await newer_ctrl.shutdown()


async def test_hosted_write_ignoring_cancellation_does_not_block_shutdown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(virtual_sliders_module, "_SHUTDOWN_WAIT_S", 0.05)
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    release = asyncio.Event()
    entered = asyncio.Event()

    async def wedged(_name: str, _value: Any) -> None:
        entered.set()
        await _ignore_cancellation_until(release)

    monkeypatch.setattr(rig.host, "set_variable", wedged)
    await rig.host.simulate_bus_write("intensity", 880)
    await rig.sleep.release_all()
    await asyncio.wait_for(entered.wait(), timeout=2)
    try:
        await finishes(ctrl.shutdown())
        assert rig.host.stopped
        with pytest.raises(bus_module.BusStartFencedError):
            bus_module.RpcBusAdapter()._begin_session()
        # Another controller saves a newer choice before the stuck write returns.
        newer = _InputRig(tmp_path / "state.json")
        newer_ctrl = await newer.start("gesture_50")
        await newer_ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "passthrough")
        saved = (tmp_path / "state.json").read_text()
        published = len(rig.mqtt.published)
    finally:
        release.set()
        await _settle(10)
    assert (tmp_path / "state.json").read_text() == saved
    assert len(rig.mqtt.published) == published
    bus_module.RpcBusAdapter()._begin_session()
    await newer_ctrl.shutdown()


async def test_live_modes_migrate_legacy_cancel_timers_and_restore(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start()
    select = next(
        json.loads(p) for t, p, _ in rig.mqtt.published if t.startswith("homeassistant/select/")
    )
    assert set(select["options"]) == {"passthrough", "virtual_dimmer", "stepped", "gesture_50"}
    assert ctrl.state_for("fan").mode.value == "virtual_dimmer"
    rig.bus.commands.clear()
    await rig.host.simulate_bus_write("on", 0)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "gesture_50")
    assert rig.host.variables["intensity"] == 500
    await rig.host.simulate_bus_write("intensity", 900)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "stepped")
    await rig.sleep.release_all()
    assert not rig.events()
    assert not rig.bus.commands
    await ctrl.shutdown()
    ctrl = await rig.start()
    assert ctrl.state_for("fan").mode.value == "stepped"
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "passthrough")
    assert rig.face.variables["slider_config:0"].value == REAL_PANEL_SLIDER_CONFIG_0_B64
    await rig.host.simulate_bus_write("on", 0)
    await rig.host.simulate_bus_write("intensity", 100)
    await rig.sleep.release_all()
    assert not rig.events()
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "virtual")
    assert ctrl.state_for("fan").mode.value == "virtual_dimmer"
    await ctrl.shutdown()


async def test_gesture_spring_back_while_logically_off(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("gesture_50")
    assert rig.host.variables["intensity"] == 500
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_light", '{"state":"OFF","brightness":5}')
    assert rig.host.variables["on"] == 1
    assert rig.host.variables["intensity"] == 500
    for raw in (700, 501):
        await rig.host.simulate_bus_write("intensity", raw)
    assert not rig.events()
    await rig.sleep.release_all()
    assert rig.host.variables["intensity"] == 500
    await rig.host.simulate_bus_write("intensity", 499)
    await rig.sleep.release_all()
    await rig.host.simulate_bus_write("intensity", 500)
    await rig.sleep.release_all()
    assert [(e["event_type"], e["step_delta"]) for e in rig.events()] == [
        ("swipe_up", 1),
        ("swipe_down", 2),
    ]
    assert not ctrl.state_for("fan").is_on
    assert rig.host.variables["intensity"] == 500
    await ctrl.shutdown()


async def test_stepped_snap_hysteresis_and_dynamic_discovery(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    discovery = next(
        json.loads(p) for t, p, _ in rig.mqtt.published if t.startswith("homeassistant/event/")
    )
    assert "step_6" in discovery["event_types"]
    await rig.host.simulate_bus_write("intensity", 700)
    await rig.host.simulate_bus_write("intensity", 260)
    assert not rig.events()
    await rig.sleep.release_all()
    assert rig.sleep.requested[-1] == 0.4
    assert rig.host.variables["intensity"] == 280
    for raw in (371, 369, 1000):
        await rig.host.simulate_bus_write("intensity", raw)
        await rig.sleep.release_all()
    assert [e["event_type"] for e in rig.events()] == ["step_2", "step_6"]
    assert rig.host.variables["intensity"] == 1000
    await ctrl.shutdown()


async def test_stepped_events_report_previous_step_and_signed_delta(tmp_path: Path) -> None:
    # Up/down-only loads (RF fan speeds, stepped dimmers) need the move, not
    # just the destination: HA cannot recover the prior step from the event.
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    for raw in (260, 1000):
        await rig.host.simulate_bus_write("intensity", raw)
        await rig.sleep.release_all()
    await rig.host.simulate_bus_write("intensity", 820)
    await rig.host.simulate_bus_write("on", 0)
    await rig.sleep.release_all()
    assert [(e["event_type"], e["previous_step"], e["step_delta"]) for e in rig.events()] == [
        ("step_2", 6, -4),
        ("step_6", 2, 4),
        ("step_1", 6, -5),
    ]
    await ctrl.shutdown()

    # The persisted step is the reference after a restart.
    rig.mqtt.published.clear()
    ctrl = await rig.start()
    await rig.host.simulate_bus_write("intensity", 640)
    await rig.sleep.release_all()
    assert [(e["event_type"], e["previous_step"], e["step_delta"]) for e in rig.events()] == [
        ("step_4", 1, 3)
    ]
    await ctrl.shutdown()


def _fifo_gate_first_intensity_write(
    rig: _InputRig, monkeypatch: pytest.MonkeyPatch
) -> tuple[asyncio.Event, asyncio.Event]:
    """Hold the first hosted intensity write; later writes queue strictly FIFO."""
    entered = asyncio.Event()
    release = asyncio.Event()
    fifo = asyncio.Lock()
    set_variable = rig.host.set_variable

    async def gated(name: str, value: Any) -> None:
        if name != "intensity":
            await set_variable(name, value)
            return
        async with fifo:
            if not entered.is_set():
                entered.set()
                await release.wait()
            await set_variable(name, value)

    monkeypatch.setattr(rig.host, "set_variable", gated)
    return entered, release


async def _drain(rig: _InputRig, *pending: asyncio.Future[Any]) -> None:
    await asyncio.wait_for(asyncio.gather(*pending), timeout=2)
    for _ in range(3):
        await rig.sleep.release_all()


@pytest.mark.parametrize(
    ("second_raw", "second"), [(1000, ("step_6", 2, 4)), (810, ("step_5", 2, 3))]
)
async def test_stepped_events_publish_in_classification_order_during_slow_snap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    second_raw: int,
    second: tuple[str, int, int],
) -> None:
    # A later move (exact notch, or another snap) must not overtake an earlier
    # event still waiting on its spring-back write: the chain drives pulses.
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    entered, release = _fifo_gate_first_intensity_write(rig, monkeypatch)
    await rig.host.simulate_bus_write("intensity", 260)
    await rig.sleep.release_all()
    await asyncio.wait_for(entered.wait(), timeout=2)
    await rig.host.simulate_bus_write("intensity", second_raw)
    await rig.sleep.release_all()
    release.set()
    await _drain(rig)
    events = rig.events()
    assert [(e["event_type"], e["previous_step"], e["step_delta"]) for e in events] == [
        ("step_2", 6, -4),
        second,
    ]
    assert [e["seq"] for e in events] == [1, 2]
    assert ctrl.state_for("fan").last_event == second[0]
    await ctrl.shutdown()


async def test_bottom_contact_during_slow_snap_publishes_after_the_settled_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    entered, release = _fifo_gate_first_intensity_write(rig, monkeypatch)
    await rig.host.simulate_bus_write("intensity", 260)
    await rig.sleep.release_all()
    await asyncio.wait_for(entered.wait(), timeout=2)
    rig.clock.advance(0.42)
    contact = asyncio.ensure_future(rig.host.simulate_bus_write("on", 0))
    await rig.sleep.release_all()
    release.set()
    await _drain(rig, contact)
    events = rig.events()
    assert [(e["event_type"], e["previous_step"], e["step_delta"]) for e in events] == [
        ("step_2", 6, -4),
        ("step_1", 2, -1),
    ]
    assert [e["seq"] for e in events] == [1, 2]
    assert rig.host.variables["intensity"] == 100
    assert ctrl.state_for("fan").last_event == "step_1"
    await ctrl.shutdown()


async def test_failed_snap_write_does_not_block_later_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    set_variable = rig.host.set_variable
    failed = False

    async def fail_once(name: str, value: Any) -> None:
        nonlocal failed
        if name == "intensity" and not failed:
            failed = True
            raise RuntimeError("hosted write lost")
        await set_variable(name, value)

    monkeypatch.setattr(rig.host, "set_variable", fail_once)
    await rig.host.simulate_bus_write("intensity", 260)
    await rig.sleep.release_all()
    await rig.sleep.release_all()
    await rig.host.simulate_bus_write("intensity", 1000)
    await asyncio.wait_for(rig.sleep.release_all(), timeout=2)
    assert [e["event_type"] for e in rig.events()][-1] == "step_6"
    await ctrl.shutdown()


async def test_hung_snap_write_delays_later_events_only_for_the_order_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(virtual_sliders_module, "_EMIT_ORDER_WAIT_S", 0.05)
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    entered, release = _fifo_gate_first_intensity_write(rig, monkeypatch)
    await rig.host.simulate_bus_write("intensity", 260)
    await rig.sleep.release_all()
    await asyncio.wait_for(entered.wait(), timeout=2)
    await rig.host.simulate_bus_write("intensity", 1000)
    await rig.sleep.release_all()
    assert not rig.events()
    for _ in range(40):
        if rig.events():
            break
        await asyncio.sleep(0.01)
    assert [e["event_type"] for e in rig.events()] == ["step_6"]
    release.set()
    await _drain(rig)
    assert [e["event_type"] for e in rig.events()] == ["step_6", "step_2"]
    await ctrl.shutdown()


async def test_fine_stepped_position_survives_restart_and_on_off_commands(
    tmp_path: Path,
) -> None:
    # 8-bit HA brightness cannot address every notch of a 200-step slider;
    # neither a restart nor an on/off command may move it to a neighbour.
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped", num_steps=200)
    await rig.host.simulate_bus_write("intensity", 141)
    await rig.sleep.release_all()
    assert ctrl.state_for("fan").step == 10
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_light", '{"state":"OFF"}')
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_light", '{"state":"ON"}')
    assert ctrl.state_for("fan").step == 10
    assert rig.host.variables["intensity"] == 141
    await ctrl.shutdown()

    rig.mqtt.published.clear()
    ctrl = await rig.start(num_steps=200)
    assert ctrl.state_for("fan").step == 10
    assert ctrl.state_for("fan").raw_intensity == 141
    await rig.host.simulate_bus_write("intensity", 304)
    await rig.sleep.release_all()
    assert [(e["event_type"], e["previous_step"], e["step_delta"]) for e in rig.events()] == [
        ("step_46", 10, 36)
    ]
    await ctrl.shutdown()


async def test_dimmer_step_events_do_not_claim_a_stepped_delta(tmp_path: Path) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("virtual_dimmer")
    await rig.host.simulate_bus_write("intensity", 900)
    await rig.host.simulate_bus_write("intensity", 950)
    events = rig.events()
    assert events
    assert all("previous_step" not in e and "step_delta" not in e for e in events)
    await ctrl.shutdown()


async def test_bottom_out_and_return_are_not_taps_and_real_taps_still_toggle(
    tmp_path: Path,
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("virtual_dimmer")
    await rig.host.simulate_bus_write("intensity", 170)
    rig.clock.advance(0.74)
    await rig.host.simulate_bus_write("on", 0)
    assert rig.host.variables["on"] == 1
    assert rig.host.variables["intensity"] == 100
    assert ctrl.state_for("fan").brightness == 1
    await rig.host.simulate_bus_write("on", 1)
    await rig.sleep.release_all()
    assert not any(e["event_type"].endswith("_tap") for e in rig.events())
    rig.clock.advance(0.76)
    await rig.host.simulate_bus_write("on", 0)
    await rig.sleep.release_all()
    assert rig.events()[-1]["event_type"] == "single_tap"
    assert not ctrl.state_for("fan").is_on
    assert rig.host.variables["on"] == 1
    await ctrl.shutdown()
    ctrl = await rig.start()
    assert not ctrl.state_for("fan").is_on
    assert rig.host.variables["on"] == 1
    for value in (0, 1, 0):
        await rig.host.simulate_bus_write("on", value)
    await rig.sleep.release_all()
    assert rig.events()[-1]["event_type"] == "triple_tap"
    assert ctrl.state_for("fan").is_on
    await ctrl.shutdown()


@pytest.mark.parametrize("mode", ["virtual_dimmer", "stepped", "gesture_50"])
async def test_light_feedback_does_not_clear_bottom_contact_window(
    tmp_path: Path, mode: str
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start(mode)
    await rig.host.simulate_bus_write("intensity", 310)
    await rig.sleep.release_all()
    rig.clock.advance(0.5)
    await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_light", '{"state":"OFF"}')
    rig.clock.advance(0.25)
    await rig.host.simulate_bus_write("on", 0)
    assert rig.host.variables["on"] == 1
    assert rig.host.variables["intensity"] == (500 if mode == "gesture_50" else 100)
    await rig.host.simulate_bus_write("on", 1)
    await rig.sleep.release_all()
    assert not ctrl.state_for("fan").is_on
    assert not any(e["event_type"].endswith("_tap") for e in rig.events())
    if mode == "gesture_50":
        assert [(e["event_type"], e["step_delta"]) for e in rig.events()] == [("swipe_down", 2)]
    elif mode == "stepped":
        assert [e["event_type"] for e in rig.events()] == ["step_2", "step_1"]

    rig.clock.advance(0.001)
    await rig.host.simulate_bus_write("on", 0)
    await rig.sleep.release_all()
    assert rig.events()[-1]["event_type"] == "single_tap"
    assert ctrl.state_for("fan").is_on
    await ctrl.shutdown()


async def test_mode_change_during_state_publish_preserves_dimmer_swipe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("virtual_dimmer")
    publish = rig.mqtt.publish

    async def change_mode(topic: str, payload: str, retain: bool = False) -> None:
        await publish(topic, payload, retain)
        if retain and json.loads(payload)["mode"] == "virtual_dimmer":
            await ctrl.on_mqtt_command(_INPUT_TOPIC + "set_mode", "gesture_50")

    monkeypatch.setattr(rig.mqtt, "publish", change_mode)
    await rig.host.simulate_bus_write("intensity", 250)
    assert rig.host.variables["intensity"] == 500
    (event,) = rig.events()
    assert event["event_type"] == "swipe_down"
    assert event["raw_intensity"] == 250
    assert "step_delta" not in event
    await ctrl.shutdown()


async def test_bottom_contact_snaps_before_mqtt_feedback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _InputRig(tmp_path / "state.json")
    ctrl = await rig.start("stepped")
    await rig.host.simulate_bus_write("intensity", 310)
    publish = rig.mqtt.publish

    async def check_position(topic: str, payload: str, retain: bool = False) -> None:
        assert rig.host.variables["on"] == 1
        assert rig.host.variables["intensity"] == 100
        await publish(topic, payload, retain)

    monkeypatch.setattr(rig.mqtt, "publish", check_position)
    await rig.host.simulate_bus_write("on", 0)
    await rig.sleep.release_all()
    assert [e["event_type"] for e in rig.events()] == ["step_1"]
    await ctrl.shutdown()


async def test_ble_replay_ignored_and_double_scene_plus_raw_tap(tmp_path: Path) -> None:
    class ReplayingHost(FakeVirtualPeripheralHost):
        async def start(self) -> None:
            await super().start()
            await self.simulate_bus_write("on", 0)
            await self.simulate_bus_write("intensity", 750)

    hosts: list[ReplayingHost] = []

    def factory(spec: VirtualPeripheralSpec, cb: Any) -> ReplayingHost:
        hosts.append(ReplayingHost(spec, cb))
        return hosts[-1]

    spec = VirtualSliderSpec.for_ble_switch(
        "fan",
        "Fan",
        "switch",
        default_mode=SliderMode.GESTURE_50,
        scene_double_tap="double",
    )
    switch = BrilliantDevice(
        device_id="ble_mesh",
        peripheral_id=spec.config_peripheral_id,
        name="Switch",
        kind=DeviceKind.UNKNOWN,
        variables={"slider_config": Variable("slider_config", REAL_PANEL_SLIDER_CONFIG_0_B64)},
    )
    sleeper = FakeSleeper()
    ctrl = VirtualSliderController(
        _ConfigurableFakeBus([switch]),
        FakeMqtt(),
        "test",
        PANEL_DEV_ID,
        [spec],
        factory,
        tmp_path / "slider.json",
        sleep=sleeper,
        clock=FakeClock(),
    )
    await ctrl.start()
    await sleeper.release_all()
    assert ctrl.state_for("fan").event_seq == 0
    assert hosts[0].variables["on"] == 1
    assert hosts[0].variables["intensity"] == 500
    await ctrl.on_bus_device_change(
        BrilliantDevice(
            device_id=PANEL_DEV_ID,
            peripheral_id="execution_peripheral",
            name="Execution",
            kind=DeviceKind.UNKNOWN,
            variables={
                "last_executed_scene_id": Variable(
                    "last_executed_scene_id", "double", timestamp_ms=1
                )
            },
        )
    )
    await hosts[0].simulate_bus_write("on", 0)
    await sleeper.release_all()
    assert ctrl.state_for("fan").last_event == "triple_tap"
    await ctrl.shutdown()


class _SlowlyClosedHost(FakeVirtualPeripheralHost):
    """Stays in its close until released, and counts the closes."""

    closing: asyncio.Event
    release: asyncio.Event
    made: list[_SlowlyClosedHost]

    def __init__(self, spec: VirtualPeripheralSpec, on_external_set: Any) -> None:
        super().__init__(spec, on_external_set)
        self.closes = 0
        self.made.append(self)

    async def shutdown(self) -> None:
        self.closes += 1
        self.closing.set()
        await self.release.wait()
        await super().shutdown()


def _slowly_closed_hosts() -> type[_SlowlyClosedHost]:
    class Host(_SlowlyClosedHost):
        closing = asyncio.Event()
        release = asyncio.Event()
        made: list[_SlowlyClosedHost] = []

    return Host


async def test_overlapping_shutdowns_close_every_host_once(tmp_path: Path) -> None:
    ctrl = _RecoveryRig(tmp_path / "state.json").controller(("left", 0), ("right", 1))
    hosts = _slowly_closed_hosts()
    ctrl._host_factory = hosts
    await ctrl.start()

    closers = [asyncio.create_task(ctrl.shutdown()) for _ in range(2)]
    await hosts.closing.wait()
    await _settle()
    # A start that goes on after it was given up can still add a slider.
    late = hosts(hosts.made[0].spec, hosts.made[0].on_external_set)
    ctrl._hosts["late"] = late
    hosts.release.set()
    await asyncio.gather(*closers)

    assert [host.closes for host in hosts.made] == [1, 1, 1]
    assert ctrl._hosts == {}


async def test_start_that_ends_cancelled_after_the_shutdown_closes_its_late_slider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = _RecoveryRig(tmp_path / "state.json")
    ctrl = rig.controller(("left", 0), ("right", 1))
    hosts = _slowly_closed_hosts()
    hosts.release.set()
    ctrl._host_factory = hosts
    waiting, answer = asyncio.Event(), asyncio.Event()

    async def subscribe(topic: str) -> None:
        if len(hosts.made) == 2:
            raise asyncio.CancelledError
        waiting.set()
        try:
            await answer.wait()
        except asyncio.CancelledError:
            await answer.wait()  # the cancellation is lost, as in wait_for on Python 3.10

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    start = asyncio.create_task(ctrl.start())
    await waiting.wait()
    start.cancel()
    await _settle()
    await ctrl.shutdown()
    answer.set()
    await asyncio.wait({start}, timeout=5)

    assert start.cancelled()
    assert [host.closes for host in hosts.made] == [1, 1]
