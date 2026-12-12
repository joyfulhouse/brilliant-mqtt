# Screen handoff: offline bridge contract (#239)

There is no rollout entry or production caller. `Bridge` without `screen_hooks`
keeps the original native discovery, state and command protocol. Never construct
hooks from MQTT, a plugin declaration or a self-reported status. This is the
bridge side of [stock replacement](component-plugins.md), not a firmware driver.

## Trusted driver sequence

1. Inject `ScreenHooks` on the **panel** bridge only. Supply the reviewed saved
   peripheral inventory, the last durable generation, a local lease check, a
   bounded screen setter and a synchronous loss notification. The helper must
   persist intent before use and never reuse a generation across sessions.
   The setter gets only `(generation, semantic key, canonical value)`; it must
   check the lease again at actuation and await actual settlement. The loss
   callback must revoke local readiness without waiting for MQTT.
2. Reconcile native inventory. Screen routes start closed. Await
   `bridge.screen.fence(new_generation)` before either transfer. It blocks new
   writes, cancels waiting native tickets and waits for actual settlement of
   issued commands, maintenance writes and helper setters. A drain timeout is
   a failure, **not** permission to transfer. `False` after drain means retained
   cleanup debt: prohibit kiosk activation, but do not block local stock rescue.
3. Only after verified probation and an explicit local grant call
   `route_kiosk(generation, observed)`. Supply a complete snapshot of the
   semantically equivalent, supported screen fields. `observe(generation, values)`
   refreshes that exact set. Never substitute requested values for observations.
   Unsupported stock controls stay withdrawn. No gestures are mapped today.
4. For restoration, fence a newer generation, verify the saved stock service and
   native route inventory independently, then await `route_stock(generation)`.
   Persist cleanup debt on `False`. Retry with a fresh fence and explicit stock
   grant. Broker loss permanently revokes this session. A new session must
   repeat cleanup from the saved inventory and generation floor, **not** infer
   an owner from the broker or automatically restart the kiosk.

## MQTT boundary

Equivalent entities keep their discovery IDs. Kiosk state uses the single fixed
`brilliant/<panel>/plugins/ha_kiosk/state` topic and commands use `set_<key>` in
that namespace. Native shared state is reprojected without the transferred
fields; an empty projection deletes the retained state. The panel ledger tracks
native state and discovery. The fixed plugin state and both sets of command
topics are explicitly tombstoned at QoS 1 on every fence, even after a restart
with no in-memory subscriptions. The helper journal owns retry debt.

Only in injected mode, both owners' HA command templates send
`generation:issued_microseconds:value`. Per-topic issuance doubles as an
increasing ID. Retained, duplicate, pre-commit, future and over-five-second-old
messages are rejected. This requires synchronized clocks and a broker policy
forbidding retained command publishes (a broker may forward a live retained
publish with its retain bit cleared). The envelope is not authentication.

Still unqualified: firmware-specific trusted IPC, independent watchdog and
stock recovery, broker ACLs, HA template/clock interoperability, offline wired
controls, actual outage timing, release/resource review and real OTA survival.
No hardware or service operation is authorized by these tests.
