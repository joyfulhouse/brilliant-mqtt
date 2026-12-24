# Architecture

How brilliant-mqtt is structured and why.

## Overview

Each Brilliant Control panel runs a complete internal control plane: an Apache
Thrift message bus over a local unix socket that every on-panel peripheral —
including Brilliant's own HomeKit bridge — uses to read device state, subscribe
to changes, and drive loads. There is no off-box API, so the bridge is an
**on-panel agent**: it speaks the bus locally and mirrors devices to the home's
central MQTT broker as Home Assistant MQTT-Discovery entities, with
bidirectional control.

```
   ┌─────────────────── one Brilliant panel (× N) ─────────────────────┐
   │  uwsgi emperor ── message_bus ──(unix socket                      │
   │                      ▲  │        /var/run/brilliant/server_socket)│
   │       subscribe/get_all  │ handle_notification (state push)       │
   │  request_set_variables   ▼                                        │
   │               ┌───────────────────────────┐                       │
   │               │   brilliant-mqtt bridge   │  in /var, run by the  │
   │               │   RPCObserver + mapper    │  panel's python3.10   │
   │               └─────────────┬─────────────┘                       │
   └─────────────────────────────│ MQTT (tcp 1883, user `brilliant`)───┘
                                 ▼
                       central MQTT broker
                                 ▲
                                 │ MQTT Discovery (homeassistant/.../config)
                                 │ + state/command topics (brilliant/...)
                                 ▼
                        Home Assistant (native MQTT entities)
```

## Components

| Module | Responsibility | Tested |
|---|---|---|
| `bus.py` | Real `RPCObserver` adapter — connect, `get_all`, subscribe, route notifications, issue commands. **The only module that may import `lib.message_bus_api`.** | on-panel |
| `mqttio.py` | Real aiomqtt adapter — publish, subscribe, LWT, reconnect. | on-panel |
| `protocols.py` | `BusClient` / `MqttClient` Protocols — the typing seam the orchestrator depends on. | — |
| `model.py` | Normalized `BrilliantDevice` / `Variable` dataclasses + change events. | unit |
| `mapping.py` | Device → HA entity descriptor (component, capabilities). | unit |
| `discovery.py` | HA MQTT-Discovery payloads + topic builders. | unit |
| `commands.py` | Inbound MQTT command → bus variable-set translation. | unit |
| `desired_state.py` | Operator desired-state store for the motion vars (`RECONCILED_VARS`) — in-memory + durable JSON under `/var`; feeds the bridge's drift re-assertion. | unit |
| `motion_derive.py` | Score-derived motion for mesh loads: rewrites `movement_detected` from `motion_score` ≥ high-threshold with a hold window (the firmware latch never fires — poc-findings §8c). Applied by the bridge in every snapshot path. | unit |
| `heartbeat.py` | Bus-liveness heartbeat: atomically stamps a tmpfs file after every successful `get_all()` so the independent `brilliant_bus_watchdog` package can detect a wedged bus session (see Data Flow). | unit |
| `bridge.py` | Orchestrator: reconcile, change → state publish, command → bus, desired-state enforcement. | unit (fakes) |
| `mesh_pending.py` | Mesh primary write state machine: pending records, confirm/settle timers, write generations and feedback records; confirms by observation and applies a detached RPC's late outcome (#46/#225). No bus or MQTT imports. | unit |
| `wired_feedback.py` | Pure reducer and renderer for wired-primary native observations, provisional requests, deadlines, and MQTT publication debt. | unit |
| `mesh_leader.py` | Fleet-wide mesh leader election over MQTT (retained priority claim + heartbeat); gates the mesh bridge's publishes and writes. | unit |
| `ha_control_protocol.py` | Versioned `brilliant/ha-control/v1` MQTT wire contract (shared verbatim with the HA integration): topic builders, canonical JSON encoding, strict payload validation. | unit |
| `thrift_binary.py` | Bounded decoder for base64 Thrift `TBinaryProtocol` structs — no generated Thrift types, explicit read/growth budgets against untrusted input. | unit |
| `scene_codec.py` | Typed scene/mode records reduced from Brilliant bus variables (catalog + execution decoding). | unit |
| `scene_state.py` | Durable, strictly validated scene-transport state: execution watermarks, pending intents, delivery outboxes (`SCENE_WATERMARK_FILE`). | unit |
| `scene_bridge.py` | Bidirectional scene/mode transport on the *shared* bus/MQTT sessions — catalogs out, confirmed scene/mode commands in. Opt-in via `SCENE_BRIDGE_ENABLED`. | unit |
| `cleanup_legacy_mirror.py` | Dry-run-first CLI removing peripherals persisted by the retired HA-mirror experiments (strict allowlists; see [ha-mirror.md](ha-mirror.md)). Not part of the bridge runtime. | unit |
| `config.py` | Env-driven settings. | unit |
| `__main__.py` | Entry point: wire real adapters, run the loop. | thin |

## Data Flow

- **Read path:** on (re)connect the bridge reconciles — retained discovery +
  state for every in-scope device; afterwards, bus push notifications
  (`handle_notification`) update the state topics within ~1 s. A fast scoped
  poll (default every 2 s) publishes any payload diffs the pushes missed, and
  a periodic full re-sync (default every 5 min) repairs discovery
  (level-triggered).
- **Command path:** HA publishes JSON to `brilliant/<panel>/<device>/set`; the
  bridge translates it (e.g. HA brightness 0–255 → device range) and calls
  `request_set_variables_in_peripheral` on the bus. Wired primaries publish a
  bounded provisional projection while keeping native observations separate.
  Bus captures carry per-field issue eras; pushes are partial and full reads
  are complete. A missing `on` in a full read publishes unknown. The pure
  reducer decides whether native values are observed, ambiguous, or
  unconfirmed, and its native publication debt clears only on MQTT acceptance.
  The 20 s window starts at successful RPC completion and cannot be extended
  by replacements. See
  [wired-write-feedback.md](reference/wired-write-feedback.md). Mesh primaries
  retain their separate behavior: state is held at `null` (HA `unknown`) until
  the existing mesh resolver settles the write (issue #66).
- **Bus write path:** every write takes a per-bus-device `asyncio.Lock`
  (the panel's own CONTROL id, `ble_mesh`) so same-device writes serialize
  and a newer command can never actuate before an older one still in flight;
  reads (`get_all`/`get_device`/`get_peripheral`) never take it, so a stalled
  mesh write cannot freeze the hot poll. The 5 s caller deadline starts only
  once the lock is held (queue wait and RPC time are logged separately). At
  the deadline the caller gets `TimeoutError` but the closed-source RPC is
  **not cancelled**: it runs on detached, keeps its device lock until it
  settles, and logs its late completion or exception with the total latency
  and receipt. Every admitted write reports its native outcome on its
  admission ticket (`mark_settled`), including detached, cancelled and
  never-issued writes. A mesh primary that times out this way arms the normal
  pending record (placeholder receipt), so HA shows `unknown`; the last
  snapshot is never republished as truth. While that RPC is still running the
  mirror carries the pre-write value, so differing observations are ignored
  until the ticket reports the late outcome (issue #225): a late failure
  publishes `failed`, a late acceptance re-arms a full 80 s confirm window, and
  a late timeout or cancellation resumes normal contradiction handling.
  Acceptance is installed synchronously at native return and fenced against
  older captures in the adapter's existing sequence domain. Its fixed
  monotonic timer runs independently of MQTT publication, so broker delay
  cannot renew the confirmation window. Matching freshness uses native capture
  time, rather than delivery time. Newer contradictions take precedence over
  old matching evidence at expiry, and reconnect retires the old session's
  pending evidence.
  Only a write still unresolved at the fixed 15 s hard cap latches the
  write-timeout flag, and the coordinator rebuilds the session on its next
  tick; a single 5 s timeout no longer triggers a rebuild. No retry,
  coalescing or batching happens at the bus layer (issue #72).
- **Availability:** `brilliant/<panel>/availability` with an MQTT LWT —
  `offline` the moment the agent dies; systemd restarts it; reconnect
  re-reconciles.
- **Bridge meta:** retained `brilliant/<panel>/bridge` JSON
  (`{"agent_version", "panel_firmware"}`), republished on every reconcile. The
  machine contract for the companion HA integration (OTA detection + agent-update
  entity); the firmware tag is also exposed as a per-panel diagnostic sensor.
  Never published for the reserved `mesh` pseudo-panel.
  The nested `diag` object carries bounded, process-lifetime response counters
  and timing samples; see [Response diagnostics](reference/diagnostics.md) for
  the schema, timing populations, and transport-acknowledgment limitations.
- **Self-healing:** the panel lib's notification stream can die *silently*
  while the process lives, freezing both pushes and the observer's
  `get_all()` mirror (live pilot finding). Three layers compensate: the
  processor's reconnect callback triggers re-subscribe + full reconcile; the
  hot poll bounds staleness at its cadence; and a stale-stream watchdog
  rebuilds the whole session when no push arrives for `BUS_STALE_SECONDS`.
- **Bus-health watchdog:** a separate `brilliant_bus_watchdog` package (own
  systemd service, resource-capped, mirrors `brilliant_wifi_watchdog`) polls
  the heartbeat file `heartbeat.py` writes and reboots the panel once it goes
  stale ≥30 min *and* the bridge's systemd unit is still active *and* the
  gateway is reachable — recovering a message-bus wedge that a bridge restart
  alone cannot clear, without giving the resource-capped bridge process itself
  the ability to reboot the panel.
- **BLE mesh (elected publisher):** the bus's virtual `ble_mesh` device
  (Brilliant plug-in switches/mesh dimmers, whole-home) is published under the
  reserved `mesh` pseudo-panel by exactly one panel, elected via a retained
  MQTT claim + heartbeat (`MESH_PRIORITY`, lower wins; stale after 3×
  heartbeat → failover; higher priority preempts on return). A leader without a
  usable mesh view stops its heartbeat until it recovers or any panel takes over.
  A standby claims only after a read showed that it can see the mesh, apart from
  the cases listed in `MeshLeader._may_claim`. The namespace
  never references the publishing panel, so HA sees one stable set of
  entities regardless of which panel serves them. In-process this is a second
  `Bridge` instance (panel slug `mesh`) gated by an include predicate that
  checks leadership, fed by the same bus adapter subscribed to both devices.
  A new mesh binding or a change to its type or command capabilities requires
  a reliable positive report for that peripheral or a complete read. Copied
  notification entries can refresh an existing binding's names and values,
  while preserving its type, variable membership, writability and brightness
  scale. Reports must agree with the frozen peripheral type and field
  membership; unmarked, duplicate or contradictory reports cannot grant new
  authority. Retaining an absent field in that binding does not make it a
  fresh observation for an issued command.
  The raw mesh inventory is limited to 256 members, including infrastructure
  without an HA entity. Capacity is checked before inspecting variables or
  materializing peripheral snapshots. Overflow disables mesh command service
  and clears its routes, subscriptions and feedback; wired service continues.
  A routine complete read in a healthy, settled scope blocks new mesh admissions
  until delivery settles, while existing loads and infrastructure retain native
  write eligibility and the mesh stays ONLINE. Initial uncertainty, missing or
  failed complete evidence, missing capture sequence, overflow, generation changes
  and pending cleanup instead select OFFLINE and block all new native starts,
  including infrastructure writers such as virtual-slider configuration. Recovery
  requires a newer non-empty, settled fitting read and local acceptance of the
  current ONLINE publication; an HA entity is not required for the native fence.
  Positive per-PID checks still govern entity, route and subscription creation.
  Already-issued RPCs keep their existing completion, locking and deadline contract.
  Removal evidence is limited to coherent explicit whole-device deletion.
  Per-peripheral deletion and missing IDs in complete inventories do not retire
  loads; inventory-inferred removal is deferred. An empty read never retires
  loads because the observer mirror can silently freeze or return empty
  (poc-findings section 8b). It may finish a harmless transient read fence in an
  already healthy scope, but cannot recover overflow, deletion, missing sequence,
  cleanup or initial uncertainty. Recovery requires a newer non-empty settled
  fitting read. Mesh cleanup runs in existing task storage while the shared
  session can continue panel polling and election work.
  One Bridge-owned task serializes retained ONLINE/OFFLINE publications and
  commits only the current decision. Reconcile and poll request publication
  without joining it; cancelling their callers cannot cancel the publisher.
  Leadership loss revokes mesh authority immediately and requests background
  teardown. Reacquisition waits for that teardown to exit, and final session
  shutdown joins it before adapters close. See
  [mesh availability ownership](design/mesh-availability-ownership.md).
- **Scene/mode bridge (opt-in):** when `SCENE_BRIDGE_ENABLED=1`, a
  `SceneBridge` runs on the *same* bus and MQTT sessions (no second adapter):
  it publishes the panel's scene/mode catalogs and execution events under
  `brilliant/ha-control/v1/...`, and accepts confirmed scene/mode commands
  from HA — success means an observed execution record, not a successful
  write. It hosts no peripheral and never creates configuration; the full
  ownership model and wire contract are in
  [brilliant-panel/home-assistant-integration.md](brilliant-panel/home-assistant-integration.md).

## Key Design Decisions

- **On-panel agent, not an off-box client.** The bus is unix-socket-only; no
  TCP control API exists. The agent runs where the socket is.
- **Use the on-box `RPCObserver`, never hand-roll Thrift.** The panel ships an
  auto-reconnecting async client — the same one Brilliant's HomeKit peripheral
  uses. The bridge stays within the API surface the vendor's own code exercises.
- **Python 3.10, locked.** The panel interpreter is 3.10.9 and is the runtime;
  `requires-python = ">=3.10,<3.11"`. This deliberately overrides the org-wide
  Python 3.13+ default.
- **Protocol seams for off-panel TDD.** All mapping/discovery/command/bridge
  logic is pure and unit-tested anywhere against `FakeBus`/`FakeMqtt`; only the
  two thin adapters touch the real bus and broker.
- **Retained discovery + retained state.** HA restarts recover instantly — the
  core reliability win over the HomeKit Controller path (`setup_retry`,
  entities lost across restarts).
- **Per-panel device scoping.** Each panel publishes only the device whose id
  matches `get_owning_device_id()` — its own loads and sensors — so a house
  full of panels doesn't publish the whole home graph N times over (settled by
  the Milestone-1 PoC).
- **Never trust the observer's mirror alone.** `get_all()`/`get_device()` are
  served from a notification-fed in-process cache that freezes when the push
  stream silently dies (live pilot finding). The reconnect hook, the fast
  diff-publishing poll, and the stale-stream watchdog exist specifically to
  bound how stale that mirror can get.
- **Survive firmware OTA.** App + unit live in `/var` (persistent); the
  interpreter path is stable; firmware is gated via the operator's OSTree
  mirror and the bus API is re-validated after each bump.
- **Declarative variable-entity table.** Beyond the loads, per-variable
  entities (power, panel controls, presence/privacy, diagnostics) are driven
  by one `AUX_SPECS` table in `mapping.py` — the single source of truth for
  both discovery payloads and the shared state JSON, so the template ↔
  payload contract cannot drift.
- **Resource-capped.** systemd `MemoryMax`/`CPUQuota`/`Nice` ensure a bridge
  bug cannot degrade the panel's touchscreen UI.
- **HomeKit stays paired** as a fallback control path during and after
  migration.

---

The full design spec, research evidence, and the executable implementation
plan are operator-internal working artifacts and are not part of the public
tree; the live-verified facts they produced are captured in
[`reference/poc-findings.md`](reference/poc-findings.md).
