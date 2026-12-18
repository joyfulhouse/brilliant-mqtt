# Peripheral and control surfaces

## Type system

The firmware's generated Thrift types define 106 `PeripheralType` values, numbered 0–105, and 96 named peripheral-interface packages. Three layers must be kept separate:

1. **Type:** a global numeric category such as LIGHT=27, SHADE=53, or SECURITY_SYSTEM=89.
2. **Interface:** the typed field schema a conforming peripheral may serialize.
3. **Instance:** a live peripheral whose variables may be a subset/superset, may include dynamic names, and independently marks each variable externally settable or read-only.

The message bus stores every live `Variable.value` as a string even when the interface schema says BOOL, I32, DOUBLE, STRUCT, or LIST. Complex values are binary Thrift encoded and commonly base64-encoded in snapshots. Do not parse them as JSON or guess delimiters.

## Live pilot Control

The same-build 2026-07-06 snapshot contains 25 peripherals on the pilot's own Control device:

| Type | Peripheral | Function | HA status |
|---:|---|---|---|
| 5 | `faceplate_peripheral` | PIR/light/screen motion, lux, LED, thresholds | Core readings and tuning implemented |
| 7 | `discovery_peripheral` | Local service and partner discovery | Not exposed; infrastructure |
| 9 | `remote_bridge` | Panel-to-panel distributed-device bridge | Not exposed |
| 10 | `object_store_peripheral` | Local object-store endpoint | Not exposed |
| 12 | `switch_ui` | UI activity, lock/night flags, intercom state, UI flows | Activity, child lock, night mode, identify implemented |
| 13 | `voice_peripheral` | Native Alexa state/audio configuration | Mic mute overlaps hardware; native voice kept separate |
| 15 | `art_peripheral` | Available art libraries | Native-only |
| 16 | `art_config_peripheral` | Screensaver, widgets, art configuration | Simple switches implemented; complex blobs native-only |
| 19 | `device_config_peripheral` | Name, room, gestures, sliders, intercom receive, orientation | Sliders/intercom/double-tap timeout partly implemented |
| 20 | `motion_detection_config_peripheral` | Screen wake/sleep behavior | Implemented |
| 22 | `hardware_peripheral` | Screen/audio/OTA/privacy/CPU/rootfs/governance | High-value safe subset implemented |
| 27 | `gangbox_peripheral_0` | Wired dimmable light | On/off, intensity, power, temp, fault implemented |
| 29 | `wifi_peripheral` | Wi-Fi/Ethernet state and requests | Connectivity status implemented |
| 30 | `analytics_peripheral` | Analytics endpoint configuration | Not exposed |
| 33 | `execution_peripheral` | Scene/state/mode execution and handlers | Scene/mode bridge implemented off-panel; Office hardware acceptance pending |
| 37 | `bootstrap` | Authentication/home join/pivot | Provisioning-only |
| 42 | `gangbox_config_peripheral` | Gang count and process configuration | Diagnostic/configuration infrastructure |
| 43 | `faceplate_uart_status_peripheral` | Faceplate firmware status | Not exposed |
| 44 | `gangbox_uart_status_peripheral_0` | Gang firmware, revision, reboot/beta flag | Not exposed; operationally risky |
| 46 | `gangbox_peripheral_1` | Wired always-on circuit | Power, temp, fault implemented; correctly not switchable |
| 48 | `alarm_config_peripheral` | Alarm execution/configuration | Not exposed |
| 60 | `remote_media_peripheral` | Active remote media sessions | Not exposed |
| 62 | `ble_peripheral` | Mesh proxy/topology/messages/DFU | Bridge uses mesh device state, not low-level controls |
| 66 | `homekit_peripheral` | HAP pairing, fixtures, reset/restart | Managed natively; fallback path |
| 75 | `notification_peripheral` | Notification sink/controller | Zero readable variables; protocol unknown |

### Writable does not mean suitable

Many infrastructure variables are externally settable because the native UI or service stack must operate them. Examples include process configuration, mesh update triggers, bootstrap pivots, HomeKit reset, UART reboot, and execution handler state. The HA integration should expose only a reviewed semantic subset.

## Wired loads

### LIGHT (27)

Required schema fields are `on`, `dimmable`, and `intensity`. Optional fields include:

- `max_intensity_value`, `minimum_dim_level`, `maximum_dim_level`, and `dimming_edge`;
- `low_wattage`, `multi_way`, `on_off_inverted`, and dim-smoothing configuration;
- `display_name`, `room_assignment`, and ULID;
- `temperature`, `is_safe`, voltage references, current sensing, and power notification configuration;
- diagnostic/break-circuit fields used by compatibility and factory flows.

Live values use an intensity scale whose denominator is `max_intensity_value` (1000 on the pilot wired dimmer). HA brightness 0–255 must be scaled, rounded, and clamped. `minimum_dim_level` is calibration, not the current minimum brightness request.

### GENERIC_ON_OFF (45) and OUTLET (40)

These use `on` for control and may carry display, room, power, temperature, and fault variables in a live instance. They map naturally to HA switches unless a specific instance presents dimming fields.

### ALWAYS_ON (46)

An always-on wired gang has no `on` variable. It remains useful for live watts, temperature, and fault state. Publishing it as a controllable switch would misrepresent the electrical configuration.

### Calibration and safety variables

The bridge currently omits writable calibration and electrical-mode variables such as minimum/maximum dim, `dimmable`, `low_wattage`, `multi_way`, inversion, compatibility check, and break-circuit/dimming controls. This is intentional. A future expert-only service should:

- read and store the complete baseline;
- validate model/gang type;
- use documented bounds from the native UI or interface;
- require explicit confirmation;
- restore on failure;
- never appear as default dashboard numbers/switches.

## Faceplate motion and presence

The faceplate interface defines:

- `movement_detected` and `pir_motion_score`;
- `lux`;
- hottest/coldest internal temperature;
- PIR high/low thresholds;
- enable flags for PIR scoring, lux, screen-motion detection, and light-motion detection;
- faceplate LED state.

The current bridge exposes these with advanced tuning disabled by default. `switch_ui.active` means the panel is actively in use, not room occupancy. Use motion, UI activity, and load changes as separate signals in HA rather than collapsing them into one presence sensor.

## BLE mesh

The `ble_mesh` virtual device has 40 peripherals:

- 11 LIGHT;
- 1 GENERIC_ON_OFF;
- 8 ALWAYS_ON;
- 20 SWITCH_CONFIGURATION (wire type 72, not type 20).

The 20 load peripherals share motion scoring and power-related variables in addition to normal load control. The bridge publishes them once through a priority-elected mesh leader to avoid 14 duplicates.

### Mesh load controls

Mesh LIGHT instances use `on`, `intensity`, `dimmable`, display/room information, power, compatibility flags, motion score, thresholds, and update state. Their intensity denominator can differ from wired gangs; use the instance's own scale.

Brilliant's [mesh configuration helper](https://github.com/Brilliant-Home-Technology-Public/lib/blob/ff334ea4e6ea8d683bf20e4ae22c65fb5f0c6098/src/lib/message_bus_api/peripherals/mesh_configuration_utils.py#L9-L13)
allows GENERIC_ON_OFF, LIGHT and ALWAYS_ON for switches. Its
[switch fixture](https://github.com/Brilliant-Home-Technology-Public/lib/blob/ff334ea4e6ea8d683bf20e4ae22c65fb5f0c6098/src/lib/test_helpers/data_helpers.py#L999-L1045)
defaults to LIGHT with writable `on`, `dimmable=0` and an `intensity` value.
The bridge honors the explicit dimming flag even when intensity is present.

In #307, agent 0.17.2 reported the same diagnostic for all four motion-only
switches. Each was type 46 (ALWAYS_ON) with `on: "missing"`, `dimmable: null`
and `slider_target: "external"`. The switch itself advertises no on/off value.
Mesh LIGHT (27), OUTLET (40), GENERIC_ON_OFF (45) and ALWAYS_ON (46) require
their own externally settable `on` reading of `0` or `1` for primary control.
Only LIGHT with writable `intensity` can expose brightness. A missing
`dimmable` flag retains the legacy intensity-based behavior; a flag that is
present but null, invalid or disabled suppresses brightness without removing
binary control. Copied mirror entries cannot turn brightness back on. Wired
ALWAYS_ON gangs remain monitoring-only.

If a load changes between LIGHT and SWITCH during one mesh leadership term,
the next discovery reconcile clears the previous retained primary config
before publishing its replacement. This keeps the motion entities and the
same command topic. A hot poll alone updates state, not discovery; the default
resync interval is five minutes. This cleanup uses the primary topic observed
by this leader, not a guess about what a previous leader published.

For a motion-only device, inspect its retained `brilliant/mesh/<id>/state`.
Share only the `mesh_load` object. It gives the native `type`, why `on` cannot
be used (`missing`, `read_only` or `invalid`), and the binary `dimmable` flag
or null. The `slider_target` comes from the paired type-72 `switch_config:<id>`.
It can be `missing`, `invalid`, `self`, `external` (another bus device), or a
different mesh peripheral. For that last case, `mapped_mesh` means the target
has its own light or switch mapping, `unmapped_mesh` means it lacks one, and
`unseen_mesh` means it is absent from the current inventory. This classification
never creates an alias or forwards commands. No names, target IDs or slider
blobs are included in the diagnostic.

For `external` only, the agent checks the slider's primary device and peripheral
IDs against the mesh leader's last accepted shared read (its own panel and
the mesh). A panel-side change may take until the next read to appear.
An exact match adds an `external_target` object such as
`{"type": 46, "on": "missing"}` (synthetic example). The `on` categories are
the same as above plus `writable` for an externally settable binary value.
The value itself stays private. A null `external_target` means the target could
not be matched in that read, for example when it belongs to a different panel.
The agent makes no additional bus queries. Older agents such as 0.17.2 omit
this field entirely.

The native slider resolves its primary device and peripheral IDs against the
whole-home graph. That graph includes partner devices and Brilliant virtual
devices as well as Controls. Captured panel slider configurations in this
repository target a Hue group on the `hue_bridge` device. A shared read
contains only the leader's own panel and the mesh. On a single-panel home, a
null `external_target` therefore means a partner device, a Brilliant virtual
device, or a stale reference.

Newer agents add `external_host` beside `external_target` to say where the
target lives. They derive it from the slider target's device ID and the
devices present in that read. The ID itself is never published.

| `external_host` | Meaning |
| --- | --- |
| `this_panel` | The leader's own panel, which is in the read. A null `external_target` means that panel lacks the exact peripheral. |
| `other_control` | A 32-hex Control ID not in the read: another panel, or a stale reference to a removed or replaced one. |
| `third_party` | A known partner device such as Hue, LIFX, TP-Link, Wemo or SmartThings. |
| `brilliant_virtual` | A Brilliant virtual device (`brilliant_virtual_device` or `configuration_virtual_device`). |
| `other` | Any other ID. |
| `null` | No accepted read has classified this pairing yet. |

The agent does not read partner devices. It never routes a mesh command to a
target on any of these hosts.

Even `writable` describes only the advertised variable. Neither that flag nor
a gang's power reading establishes which load responds to wall use, whether
the slider controls a group, or whether writes succeed. Wired ALWAYS_ON gangs
remain monitoring-only. For #307, share only `mesh_load` and the installed
**panel agent** and HA integration versions. If already known from ordinary
use, mention whether a separate control tracks both on and off and whether
Brilliant shows a single load, group/scene or unknown target.

Mesh motion required special handling. The firmware's `movement_detected` latch did not behave as a useful live sensor in testing. The bridge derives motion from `motion_score`, gates it on `enable_motion_score`, and reconciles the desired reporting state.

### SWITCH_CONFIGURATION

Scoped slider write verification requires `switch_config:<id>` with type 72
on both the admitted mesh member and its read-back. A verification read
cannot admit a new member or complete a pending mesh inventory. Type 20 is
MOTION_DETECTION_CONFIGURATION, not a switch binding.

Configuration fields include:

- `display_name`, `room_assignment`, firmware/hardware identity;
- `slider_config` and optional light binding;
- `status_light_max_brightness`;
- `double_tap_enabled` and scene association in dynamic configuration;
- cap-touch tuning, connectivity, update, and reboot fields.

No normal button-press/event variable was found. A physical action invokes its configured binding and the resulting target state changes. `status_light_max_brightness` is a reasonable future expert number; reboot/DFU/cap-touch internals are not.

## Hardware, display, and governance

The hardware interface includes screen brightness/on state and schedule, output/alert volume, mic mute, CPU temperature, boot/release data, update enablement, tracked release stage, rootfs status, camera/privacy status, SoC type, cap-touch count, remote assistance, reset/reboot timers, software-integrity challenge, and HomeKit-token regeneration.

Current safe mappings include:

- screen on and brightness;
- mic mute and output/alert volume;
- speaker ducking and low-temperature mode as opt-in configuration;
- CPU temperature and firmware tag diagnostics;
- firmware auto-update and remote assistance, disabled by default;
- camera and privacy status as read-only diagnostics.

The live bus enforces `externally_settable`. `camera_on` and `privacy_toggle` are read-only and cannot be promoted to switches through the normal set path.

Root SSH, reverse SSH, reset-all-settings, immediate update, release channel, rootfs operations, integrity challenge, and HomeKit token regeneration should remain native or guarded administrative services.

## UI, art, and lock screen

`switch_ui` carries UI activity, child lock, night/feature flags, home-screen configuration, request/reset/identify triggers, and intercom state/target/SDP/parameters. The current integration maps stable scalar controls but not dynamic home-screen layout or media session fields.

`art_config_peripheral` exposes simple booleans alongside serialized configuration:

- screensaver/art `on`;
- time/date;
- weather, music, device-status, climate, security, and solar widgets;
- art rotation and library selections;
- global/local art behavior;
- display name and room assignment.

Simple widget switches are mapped. Art libraries, rotation policies, climate/security widget objects, and home-screen layout require blob decoding and lifecycle semantics.

## Rooms, scenes, groups, modes, and execution

These cross-cutting concepts live primarily under `configuration_virtual_device` and the Control's execution peripheral.

### Scenes

Scene configuration is a binary Thrift object containing at least:

- scene ID;
- display name;
- icon resource;
- ordered per-device actions of device ID, peripheral ID, variable, and value.

The pilot home has only `all_off` and `all_on`. The execution peripheral has
`last_executed_scene_id`, validity triggers, and dynamic execution-state
variables. The bridge now implements catalog-allowlisted writes and requires a
matching dynamic execution record before reporting success; the Office hardware
gate remains pending.

### Groups

Device-group configuration supports group membership plus toggle and intensity actions. The UI can create/edit groups, count offline/unsupported devices, and display aggregate power. HA groups map conceptually, but no supported transport currently renders generic HA entities in native room/type browsing.

### Modes

Mode configuration exposes active mode and default eco behavior. The execution
peripheral includes `manual_mode_id`. The bridge catalogs existing modes,
publishes timestamped mode events, and accepts confirmed `set_mode` requests;
hardware validation requires a real configured mode. It does not conflate modes
with HA scenes or invent defaults for an empty catalog.

### State/config execution

Dynamic variables named like `execution_state:<handler>:<target>` reveal handlers for lights, scenes, art/screen, auto-update, state configs, and mesh OTA. Never wildcard-write execution-state variables; several invoke disruptive operations.

## Access, climate, environment, and media schemas

The firmware can model the following even though this installation has no native instances for most of them:

| Type | Principal interface fields | Recommended HA shape |
|---|---|---|
| LOCK (1) | `locked` | `lock` |
| SHADE (53) | continuous, position, secondary/tilt position, capabilities | `cover` |
| GARAGE_DOOR (74) | display/room, event | garage `cover` |
| THERMOSTAT (4) | ambient/target/ranges, HVAC/fan mode, capabilities | `climate` |
| CLIMATE_SENSOR (80) | temperature, humidity, alarms, battery | sensors/binary sensors |
| MUSIC (3) | playback, track, seek, volume, speakers, presets, shuffle/repeat | `media_player` |
| CAMERA (59) | display/room, sessions, streaming configuration | camera/media subsystem |
| DOORBELL (2) | camera fields plus notification configuration | camera/event/chime |
| SECURITY_SYSTEM (89) | system mode, capabilities, sensors | `alarm_control_panel` |
| WATER_SHUTOFF_VALVE (95) | valve and leak status | valve/switch + leak sensor |
| WEATHER (79) | temperature, status, sunrise/sunset, sky cover | weather/sensors |
| SOLAR (97) | configuration, estimates, savings/reset | energy sensors/button |
| HOME_ENERGY_SYSTEM (101) | display/room, solar generation today | energy sensor |

The former Tier-1 mirror implemented peripheral schemas for lights, switches,
locks, positional covers, and garage covers, but its physical-Control hosting
mechanism is deprecated and unsafe. Those schemas are research evidence, not a
supported native-tile surface. The safe baseline is documented in the
[HA integration guide](home-assistant-integration.md). Generic native types
remain gated behind Virtual Control feasibility; selected types with shipped
partner stubs have the separate, still-unproven path documented in
[native partner-stub feasibility](native-partner-stub-feasibility.md).

## Media, camera, and intercom

Media uses more than bus variables:

- GStreamer playback and capture;
- RTSP server components;
- WebRTC/SDP and ICE handling;
- `remote_sessions` and streaming configuration objects;
- intercom target/state/parameters;
- camera/live-view and remote-access gates;
- speaker/ring volume and chime assets.

The bus is the signaling/state plane; actual audio/video uses media transports. A future HA camera/intercom bridge must trace both planes, enforce privacy, bound CPU/memory, and avoid exposing bedrooms or microphones by default.

## Notifications

The `notification_peripheral` has no readable variables on the pilot, while the UI contains a large notification controller and many notification views. Likely designs include write-only/dynamic variables, subscription events, or direct service calls. The next safe step is to observe bus traffic while invoking the native Identify action and receiving a benign system alert, then correlate the notification controller's Thrift methods and dynamic peripheral changes.

## Partner virtual devices

The full graph includes partner virtual devices for systems such as Hue, LIFX, TP-Link, SmartThings, Ring, Schlage, Ecobee, Nest, Sonos, Somfy, Wemo, Hunter Douglas, and Bluesound. They demonstrate the hosting architecture but should not be blindly republished to HA:

- native HA integrations generally provide richer, maintained support;
- many Brilliant adapters remain cloud dependent;
- republishing causes duplicates and loses native integration diagnostics;
- credentials and partner-specific setup remain in Brilliant state.

The captured firmware also ships a narrower mechanism: configuration dynamic
variables can carry `PeripheralInfo(stubbed=True)`, causing the naturally owned
partner host to choose its compiled stub module and materialize the represented
native type. Brilliant's own test tool defines stubs for Hunter Douglas shades,
RemoteLock/Schlage/August locks, Ring cameras/security, SmartThings types, Genie
garage doors, and others.

This does not make active partner rings safe extension points. Read-only Office
inventory found real Schlage locks and a populated Ring camera/security ring,
which must not be mutated. It also found a remote-bridge-only Hunter Douglas
device and an empty dynamic-gated RemoteLock configuration. Those are bounded
shade-then-lock research candidates because they avoid a new owner and do not
co-manage a physical Control. Authoritative HA feedback, truthful availability,
owner/relay stability, cleanup, and disposable-home validation remain open.

Use the graph for interoperability, the dedicated gated partner-stub track, and
Virtual Control research while keeping the production forward MQTT bridge
scoped to Brilliant-owned hardware and explicitly selected home-wide Brilliant
mesh devices. Do not retry native type validation by hosting on a physical
Control. See [native partner-stub feasibility](native-partner-stub-feasibility.md).
