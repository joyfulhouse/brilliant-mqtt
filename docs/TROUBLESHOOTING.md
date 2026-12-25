# Troubleshooting

Common problems with brilliant-mqtt and how to resolve them.

> **Status:** validated against a live pilot panel (2026-06-12).

## Enabling Debug Logging

Enable verbose output first — it is the primary diagnostic tool for almost every issue below.

Set `LOG_LEVEL=DEBUG` in `/etc/brilliant-mqtt.env`, then:

```bash
systemctl restart brilliant-mqtt
journalctl -u brilliant-mqtt -f
```

Reset to `LOG_LEVEL=INFO` when done.

---

## Install

### Entities never appear in Home Assistant

1. **Check the ACL first** — Mosquitto drops denied publishes silently, with no
   error to the client. Verify the `brilliant` user has `homeassistant/#` write
   and `brilliant/#` read+write. See
   [Configuration → Broker user and ACL](CONFIGURATION.md#broker-user-and-acl)
   for the required ACL lines.
2. Confirm broker credentials in `/etc/brilliant-mqtt.env` and that the panel
   VLAN can reach the broker on port 1883.
3. Check the agent is running: `systemctl status brilliant-mqtt` on the panel.

### "This panel architecture is not supported"

Setup stopped with `unsupported_architecture`. brilliant-mqtt is qualified only
on armv7l (i.MX6) Brilliant Controls. Newer i350 panels report `aarch64` and are
**not supported yet**. This is deliberate. A contributor's experimental pilot
in [#155](https://github.com/joyfulhouse/brilliant-mqtt/issues/155#issuecomment-7065744176)
reports native bus-library import, core entities, healthy Wi-Fi and bus
watchdogs, and working Hue CA recovery. OTA survival of `/var` and HA Control
remain unverified; voice was not installed. Full qualification is still pending,
so keep the architecture check in place.

Add panel can admit one aarch64 panel only when that flow's experimental
opt-in is checked. The checkbox defaults off and is stored on that panel
alone; it does not lift the armv7l gate for any other panel. The dedicated
note is [brilliant-panel/i350-support.md](brilliant-panel/i350-support.md).

If you have an i350 and want to help qualify it, run the read-only diagnostic
from a checkout of this repo and attach the output to
[issue #155](https://github.com/joyfulhouse/brilliant-mqtt/issues/155) after
reviewing it:

```bash
ssh -o NumberOfPasswordPrompts=1 root@<panel-ip> 'sh -s' \
  < scripts/brilliant-panel/panel_diagnostics.sh > i350-diagnostics.txt
```

See [brilliant-panel/i350-support.md](brilliant-panel/i350-support.md) for what
the diagnostic collects, what is architecture-bound, and the qualification gates.

The Wi-Fi watchdog requires the `mmc1` alias target to be bound to
`sdhci-esdhc-imx` before its GPIO reset. A registered driver directory (including
`imx_sdhci_driver_present=1` in the diagnostic) is insufficient. Missing binding
evidence produces a warning and reboot-only recovery. Production binding
evidence on the armv7 pilot remains a release prerequisite.

Voice upload, configuration, enable and restart require armv7l, including repair
of an existing payload and wake-word updates. Inspection and removal remain
available on other architectures.

---

### Add or update fails with `service_crash_looping`

The pre-change snapshot samples the bridge and both watchdogs with batched
`systemctl show` calls for about 13.5 seconds, at 0.5-second intervals. An
`auto-restart` sample or a restart counter increase of at least two refuses the
snapshot with `service_crash_looping` before file reads or candidate mutation,
even when agent files are absent: a loaded service can outlive its files.
A final `reloading` state counts as running; unsettled final states,
malformed readings, timeouts, or spans from the previous round's start through
the current round's end over four seconds fail closed with
`snapshot_probe_failed`. If the normal window ends during `activating`, the
sampler can use the remaining rounds for startup to settle. It does not extend
for `unknown`, `deactivating`, an automatic restart or a changed restart count.
It retains all samples and the original 40-second deadline and 32-round cap.
Two consecutive all-stopped rounds may end sampling early. Two snapshots add
about 27 seconds to a typical installed-panel add/update, and rollback
verification uses the same sampler.

The screenshot in issue #226 proves `snapshot_probe_failed`. A crash loop is an
inferred explanation for that report, not a confirmed hardware RCA. This change
has off-device regression coverage; reporter/pilot validation remains needed.
For a repeat failure, share the `add_panel_blockers` section of the
integration diagnostics (see
[Add panel refuses to re-add a panel](#add-panel-refuses-to-re-add-a-panel)),
and say whether Add panel offered journal recovery or a separate verified
baseline discard. Do not delete a retained baseline or an entry to get past
the probe. Refs #226.

Preserve the incumbent installation. Inspect service status and recent bridge
or watchdog logs using read-only diagnostics, redacting credentials before
sharing them. Restore the old bridge's health (for example broker reachability)
and retry. An explicit release override is consumed before this check, so a
retry may need a fresh approval; an automatic admission can also be recorded.

If a crash loop starts during baseline capture, the re-snapshot refuses it and
removes that capture's unused baseline. If removal fails, the error becomes
`baseline_capture_interrupted`. Cancellation still propagates, with a sanitized
warning carrying that code if cleanup also fails; follow
[Interrupted baseline capture](canary-rollback.md#interrupted-baseline-capture).

For an existing HA panel owner, uninstall/re-add is an alternative only after
recovery is settled and retained baselines are explicitly finalized after
sign-off. Turn off both watchdog switches, then use the supported
`brilliant_mqtt.uninstall` action. That path restores virtual slider state before
removing agent files. If there is no HA panel owner, collect redacted diagnostics
and seek maintainer assistance; preserve files, pins and recovery artifacts.

### Add panel refuses to re-add a panel

Download the integration diagnostics (**Settings → Devices & services →
Brilliant MQTT → ⋮ → Download diagnostics**) right after the refusal, without
restarting Home Assistant, and share only its `add_panel_blockers` section. It
contains no addresses, hostnames, panel names or transaction IDs:

| Field | Meaning |
|---|---|
| `integration_version`, `home_assistant_version` | The running versions. |
| `panel_subentry_count` | How many panels the integration still has. |
| `unfinished_journal` | `null`, or the `phase`, `operation` and allowlisted `last_error` (`stage`, `code`) of an unfinished install or update. |
| `retained_baselines` | One row per retained rollback baseline: its `state` (`armed`, `soak`, `finalizing`, …) and `panel_configured`, whether a configured panel still owns it. `null` if the journal could not be read. |
| `last_failure` | The last Add panel refusal since Home Assistant started: its `code`; the `condition` it pointed to at that time (one of the conditions below, or `null`); and, for `snapshot_probe_failed` caused by an unsettled unit, the `service` (`component`, systemd `active_state` and `sub_state`). It is history, not current state: it is cleared only by a successful Add panel or a restart, and is not stored across restarts. |
| `blockers` | The conditions that block adding a panel right now, read from current storage: `unfinished_journal`, `journal_unreadable` or `retained_baseline_without_panel`. |

| Condition | What it means | What to do |
|---|---|---|
| `unfinished_journal` | An install or update did not finish. Every Add panel first tries to recover it. | Let Add panel recover it, or follow [canary-rollback.md](canary-rollback.md). Do not delete the journal. |
| `journal_unreadable` | The provisioning journal could not be read. | Repair Home Assistant storage and reload the integration. |
| `retained_baseline_without_panel` | A retained rollback baseline belongs to a panel that is no longer configured. Re-adding that panel is refused with `baseline_retained_finalize_first` until the baseline is settled. | Re-add the panel: Add panel offers recovery or a verified discard when it can prove one is safe. Otherwise keep the baseline and ask for help. |
| `retained_baseline` | (`last_failure` only) The refusal was `baseline_retained_finalize_first`. | As above; finalize a configured panel's baseline only after soak sign-off. |
| `retained_panel_subentry` | (`last_failure` only) The refusal was `already_configured` or `duplicate_panel`: the panel had an entry then. | Compare with `panel_subentry_count`. Remove or reconfigure the existing panel entry instead of adding it again. |
| `snapshot_probe_failed` | (`last_failure` only) The pre-change snapshot found a unit that had not settled, or could not be read (`service` is `null`). | Wait for the unit in `service` to settle, check connectivity, and retry. |
| `service_crash_looping` | (`last_failure` only) A unit kept restarting. | See [above](#add-or-update-fails-with-service_crash_looping). |

An empty `blockers` list with a `last_failure` means nothing in storage blocks
the add now; share the refusal's `code` and `condition`. Refs #226.

### Canary actions fail after a panel address change

If **Change network address** succeeds but finalize or rollback reports
`canary_operation_failed: see docs/canary-rollback.md`, follow
[Changing a panel's network address with a retained baseline](canary-rollback.md#changing-a-panels-network-address-with-a-retained-baseline).
It covers settling the baseline before a planned DHCP change and restoring
reachability at the recorded host after a change. A code-changing update can
also report `baseline_retained_finalize_first`; no update attempt is required.
Check the retained state and journal before changing addresses. Preserve the
integration and panel subentry; do not edit `.storage` or delete retained
records by hand.

## Broker host and Add panel

Use the Home Assistant host's LAN IP, or a hostname the panel can resolve.
Add-on names such as `core-mosquitto`, `*.local.hass.io`, `localhost`, and
`a0d7b954-…` work for Home Assistant and fail on the panel.

| Error | What to do |
|---|---|
| `broker_host_not_panel_reachable` | Replace the host with a LAN IP or LAN-resolvable hostname before continuing. |
| `broker_connect_failed` | Read the `host:port` and the cause (DNS, connection refused, or a generic connect failure). Correct the host and retry. A failure before activation does not leave an armed rollback baseline. |
| `broker_change_blocked_by_active_journal` | Finish or recover Add panel. Do not delete the journal by hand. |
| `broker_change_blocked_by_journal_read_error` | Repair Home Assistant storage, reload the integration, then retry. |
| `broker_change_blocked_by_add_panel_flow` | If provisioning has not started, confirm the broker form's prompt to abort the idle Add panel flow. If provisioning has started, let it finish. An idle naming or confirm step expires after 15 minutes. Restarting Home Assistant also clears a stuck flow. |

Full steps: [install/mqtt-broker.md](install/mqtt-broker.md#broker-host-for-panels).

## Connectivity

### Entities show as unavailable / panel `offline`

- The availability topic is an LWT — `offline` means the agent died or lost the
  broker. systemd restarts it (`Restart=always`); check
  `journalctl -u brilliant-mqtt` for the crash cause.
- If the agent is up but entities stay unavailable, the broker may have dropped
  the retained `online` publish — restart the unit to re-reconcile. **Repair
  bridge** in Home Assistant does this if the panel shows `offline`.

### One panel times out connecting to the broker while others connect

**Symptom.** The panel journal (`journalctl -u brilliant-mqtt`) keeps repeating
`MQTT connection failed; will reconnect after Ns`. Other panels connect normally.
During an attempt the TCP connection is `SYN_SENT` on the panel and `SYN_RECV`
on the broker. The broker received the SYN, but its SYN-ACK never reaches the
panel.

**The handshake is failing below MQTT.** Inspect runtime Wi-Fi configuration and
the network path before restarting. The service makes a best-effort attempt to
disable Wi-Fi power-save on each start (`deploy/brilliant-mqtt.service`), so a
restart can change inbound delivery if that setting previously failed. Read the
current power-save state first using the runbook linked below.
Do not change it during the diagnostic baseline. The agent already limits each
connect attempt to 10 s (aiomqtt `timeout=10.0` in `src/brilliant_mqtt/mqttio.py`).
It then retries with a backoff of 5, 10, 20 and 40 s, capped at 60 s
(`run()` in `src/brilliant_mqtt/__main__.py`).

**Known cause ([#173](https://github.com/joyfulhouse/brilliant-mqtt/issues/173)).**
One access point stopped delivering broadcast and multicast frames to its
wireless clients, while unicast kept working. Hosts on the panels' VLAN, such as
the broker host and Home Assistant, learn a panel's MAC address with a broadcast
ARP request. Those requests never reached the panels, so the hosts' neighbour
entries stayed `INCOMPLETE` or `FAILED` and the SYN-ACK never left the host. A
soft restart of the affected AP restored delivery. Two details can mislead you:

- A capture inside the broker's network namespace can still show SYN-ACKs being
  sent. That does not prove they left the host's physical interface: without a
  resolved neighbour entry they are never transmitted.
- Panels that happened to send their own traffic to the host looked healthy. The
  panel's ARP request teaches the host its MAC, so the host never needs the
  broadcast path. A "healthy" panel on the same AP can be affected too.

**Read-only checks on the broker host.** Replace the placeholders with your
values:

```sh
ip neigh show <panel-ip>              # INCOMPLETE / FAILED = MAC never learned
ip route get <panel-ip>               # direct on the VLAN interface, or via a gateway?
ss -tn state syn-recv '( sport = :1883 or sport = :8883 )'
timeout 15 tcpdump -ni <vlan-iface> -c 200 'arp and host <panel-ip>'
```

Compare with a receiver on the same VLAN that demonstrably receives fresh
broadcasts. Include a comparable **different AP** if available. A connected
panel on the suspect AP can share the fault. Broker-only evidence cannot
distinguish request loss, panel nonresponse, or reply loss. Correlate bounded,
concurrent broker, receiver and AP observations before attributing the fault.
Keep raw captures and identities private. Missing controls, capture drops or
truncated windows make absence of traffic inconclusive.

The [broadcast and ARP runbook](brilliant-panel/runbooks/broadcast-arp-vs-mqtt-diagnostics.md)
covers two **established** MQTT sessions. Follow its preflight and hard stops,
including accounting for Wi-Fi watchdog state before any RF change. A panel
stuck in the handshake fails that session prerequisite. Stop there and use
separately authorized incident evidence for the failed connection. Any recovery
needs a separate approval, one justified change and a restoration plan.

**Recovery evidence for #173.** The October 26 AP restart restored ARP and
broker-host-to-panel TCP connectivity. Verify a fresh panel-to-broker MQTT
session and command delivery separately under approved conditions. Record
broadcast reception and connectivity for every affected panel and a control
beyond the recurrence interval. The planned 48-hour watch at 30-minute intervals
needs actual results, coverage gaps and any recurrence recorded. Retained
`online`, temporary neighbour recovery and elapsed calendar time cannot establish
durable recovery. Keep software identity, responsiveness and release soak
qualification separate.

**Recurrence check for #173.** Two read-only, stdlib-only checks in
[`tools/check_group_rx.py`](../tools/check_group_rx.py) give one interval's
evidence as a compact, redacted verdict. Run them from a repository checkout.
On each affected panel and a control (an affected panel may not answer hosts
on its own VLAN; use your usual access path):

```sh
ssh root@<panel> '/data/switch-embedded/env/bin/python3 -ISB - rx --iface wlan0' \
  < tools/check_group_rx.py
```

`rx` reads the interface's `rx_packets` and `multicast` counters from
`/sys/class/net/<iface>/statistics` (or `/proc/net/dev`) twice, `--window`
seconds apart (1–600, default 60), and never reads a device address. Each
interface gets one result:

- `received`: at least `--min-frames` group-addressed frames (default 1).
- `none`: unicast arrived but no group frames. This is the #173 signature.
- `below_minimum`: some group frames, but fewer than `--min-frames`.
- `counter_zero_since_boot`: packets arrived but the counter has never
  counted a group frame. The driver may not maintain it, so this is
  inconclusive, not a fault.
- `idle` (nothing arrived), `reset` or `missing`.

The verdict is `fail` if any interface is `none` or `below_minimum`, and
`pass` only when at least one interface received and the rest were idle.
Without `--iface` it checks every `up` interface except loopback.

On the broker host (or Home Assistant host), summarise the kernel's neighbour
states for the panels without printing them:

```sh
ip -j neigh show | python3 tools/check_group_rx.py neigh --target <panel-ip> --target <control-ip>
```

`neigh` also accepts `--file` and `--dev <vlan-iface>`. Targets appear as
`target1..n` in the order given. `REACHABLE`, `STALE`, `DELAY`, `PROBE`,
`PERMANENT` and `NOARP` are usable, `INCOMPLETE` or `FAILED` fail, and a
target with no entry is inconclusive. Without targets it only summarises
state counts (`verdict` is `null`, exit 0): stale entries for departed hosts
are normal. Otherwise both commands exit 0 for `pass`, 1 for `fail` and 2 for
`inconclusive` or invalid input. Output holds counts, states, short interface
names (others become `if1..n`) and verdicts, never addresses, MACs or
hostnames.

The `multicast` counter is driver-maintained. Whether a driver updates it,
and whether it includes broadcasts, varies. Confirm that a healthy control of
the same model reports `received` before you treat `none` as a fault, and
fall back to the bounded captures above if it does not. A `pass` covers one
window only. For the 48-hour watch, record each 30-minute interval per panel
and control, including gaps, and keep fresh panel-to-broker MQTT sessions and
command delivery as separate evidence.

**Rule out the other causes:**

- **Firewall / conntrack:** check that no rule or full conntrack table drops the
  broker's reply for that panel only.
- **Asymmetric route:** `ip route get <panel-ip>` should send the reply back on
  the same path the SYN arrived on.
- **MTU:** an MTU problem usually breaks the connection after the handshake (for
  example during the TLS or MQTT CONNECT exchange), not during the handshake.

**Do not** flush neighbour tables, add permanent neighbour entries, or restart
panels while you diagnose. Each can make the symptom disappear temporarily and
hide the fault.

### Update fails with "could not connect to the panel"

An Update-entity install (or `redeploy`) retries a transient SSH connect failure
before it changes anything on the panel: host or network unreachable, connection
refused or reset, connect timeout, a temporary DNS failure, or an SSH connection
lost during connect. HA retries a failed connection only if it never reached
SSH authentication, so the password was never sent on that attempt. After a
successful pinned connection, HA can also retry a transient failure while
reading release identities.

The update makes up to 5 attempts with capped, jittered exponential backoff (at
most 5, 10, 20 and 30 seconds). The 2-minute connect limit starts when the first
attempt gets the integration's SSH slot, so waiting behind other panels' updates
does not use it up. This limit includes subsequent waits for the SSH slot and
the identity probe. During connect backoff, the
progress bar stays at 10% and each retry is logged at warning level, for example
`office: agent update connect attempt 1/5 failed (host_unreachable); retrying in 4.2 s`.
Connect-failure logs name the errno (for example `OSError 113 EHOSTUNREACH`),
not the panel address.

Other panels can use SSH during the backoff. A second update or repair of the
same panel is refused until this one finishes. Other operations on the same panel
(uninstall, reboot, component changes, refreshing staged copies) are not blocked
during the backoff. If Home Assistant unloads or reloads the integration while an
update is waiting, the update stops without connecting and does not raise a
Repair issue.

Authentication failures, host-key changes, key-exchange or protocol errors, and
release-admission refusals are not retried. Panels use password-only root SSH,
so a retried bad password could lock the panel out. When every attempt fails,
the update reports `agent update could not connect to the panel after N
attempts (errno 113 EHOSTUNREACH)`, naming the last attempt's errno. Check that
the panel is powered and on the network, then retry. If
MQTT shows the panel online but SSH from Home Assistant is unreachable, suspect a
stale neighbor (ARP) entry on the Home Assistant host's route to the panel.
Traffic from the panel toward Home Assistant usually clears it.

If the bridge archive upload times out or loses its connection before the swap,
HA can resend the same archive up to twice. Each retry uses one of the five
shared attempts. The SSH slot stays reserved. Backoff, reconnect, verification and upload
must fit within 5 minutes of the first SSH slot acquisition, including time
already spent connecting, preparing the panel and uploading. HA never repeats
admission, baseline capture or activation. See
[canary-rollback.md](canary-rollback.md) for recovery details.

To report a failed update, share these address-free fields (Refs #219):

- From the Bridge update entity's attributes: `update_stage` (the stage that
  failed, for example `connect`, `identity_probe`, `admission` or `transfer`),
  `failure_reason` (for example `host_unreachable` or `update_failed`) and
  `failure_errno` (for example `EHOSTUNREACH`). The release summary also ends
  with `Last error: EHOSTUNREACH.`
- From the integration diagnostics, the panel's `update` object: `stage`,
  `attempt`, `error`, `errno` (for example `113`) and `errno_name`.

The errno is reported for any OS-level failure, including ones that are not
retried, such as `EACCES`. The operating system's message is never exported,
because it can contain the panel address.

### Commands from HA don't drive the load

1. Check the startup log line `reconcile: N devices -> M entities, K command
   topics subscribed` (`journalctl -u brilliant-mqtt`). If it is missing, the
   initial reconcile did not complete; the periodic resync (default 5 min)
   self-heals.
2. Verify the `brilliant` ACL allows **read** on `brilliant/#` — see
   [Configuration → Broker user and ACL](CONFIGURATION.md#broker-user-and-acl)
   for the required rules.
3. Run with `LOG_LEVEL=DEBUG` and watch the full trace: mqtt receipt →
   translated command → `SetVariableResponse` from the bus.
4. If the light turns on/off right after a command, suspect the panel's own
   motion logic or an HA automation (e.g. Adaptive Lighting) re-asserting
   state — not the bridge.

---

## diyHue path

For panels driving HA lights through a local diyHue bridge — see
[the diyHue bridge guide](brilliant-panel/diyhue-bridge.md).

### A diyHue light shows on the panel but is offline / won't respond

The light populated but sits `reachable=False` (panel `status=0`) and the panel
drops its commands. Cause: the HA entity is **not tagged for diyHue**, so diyHue
never syncs its state.

1. Add `diyhue: include` to the entity under `homeassistant: → customize:` in HA
   `configuration.yaml`, run `ha core check`, then call the
   `homeassistant.reload_core_config` service. Confirm the attribute on
   `/api/states/<entity>`.
2. Restart the diyHue pod (forces a full state sync; it does **not** duplicate
   already-served lights).
3. Restart the **current Hue leader's** coordinator (`touch
   /var/run/brilliant/processes/hue_bridge_peripherals.ini`). The light should
   flip to `status=1` and become controllable.

### diyHue bridge is grayed out / "0 configured devices" / stuck "searching"

Usually the aftermath of **removing and re-adding the Hue integration on the
panel** — the removal empties the bridge's stored credential, leaving it
paired-but-empty, and the *Add Philips Hue* flow then hangs on
"press the button". The UI re-pair will not recover it; the credential must be
re-injected on the bus and the coordinator restarted. Full procedure:
[diyHue bridge → Recover a stuck / grayed-out bridge](brilliant-panel/diyhue-bridge.md#operational-runbook).

### diyHue lights appear but aren't in any room

Freshly imported diyHue lights have no room assignment, so the panel files them
under no room. Assign each light's `room_assignment` per
[diyHue bridge → Assign lights to rooms](brilliant-panel/diyhue-bridge.md#operational-runbook).

### diyHue lights all went offline after a firmware OTA or a panel restart

Two things happen on OTA/restart, and both are expected to self-heal:

- **The CA was wiped** (`/data` is replaced). The **Hue CA recovery** component
  re-appends it and restarts the coordinator within ~2 min of boot — if it is
  enabled on the panel. If lights stay dark, confirm the component is enabled on
  **every** panel (see below) — see
  [Configuration → Hue CA recovery](CONFIGURATION.md#hue-ca-recovery).
- **The Hue integration leader moved** to another panel. That's normal; the new
  leader reconnects because the CA is on all panels. If it doesn't, that panel is
  probably missing the CA — the whole reason Hue CA recovery must be enabled
  **fleet-wide**, not on a subset.

---

## Data quality

### Sensors lag or freeze (power/motion/occupancy stale for minutes)

**Why:** The panel bus's notification stream can die silently while the process
keeps running — pushes stop and bus reads serve a frozen in-process mirror
(live pilot finding, 2026-06-12).

**Built-in fixes (all on by default):**
- Hot poll (`HOT_POLL_SECONDS`, default 2 s) bounds staleness — only changed
  payloads are published.
- Reconnect hook re-reconciles after bus gaps (look for
  `bus processor reconnected` warnings in the journal).
- Stale watchdog (`BUS_STALE_SECONDS`, default 900 s) rebuilds the session
  when no push arrives.

**If sensors still lag:**
1. Confirm the deployed version has the hot poll:
   `journalctl -u brilliant-mqtt | grep version` — `HOT_POLL_SECONDS=0`
   disables it.
2. Run `LOG_LEVEL=DEBUG` and watch for `state publish` lines — a healthy bridge
   emits one within a poll interval of any bus change.
3. A motion entity that never triggers may simply be a PIR with no activity
   (verify `movement_detected` on the bus). Illuminance reads `0` while
   `enable_lux=0` on the panel (the default).

### Mesh-load motion always reads `off` (or read a stuck `on`)

**Why:** A BLE-mesh load's **Motion** binary_sensor only reflects live presence
while the device's motion-scoring subsystem is enabled. With scoring **off**
(`enable_motion_score=0`, the factory default), `movement_detected` is a frozen
latch — so the bridge publishes `motion=off` rather than the stale value
(live-verified 2026-06-14: with scoring off, mesh sensors latched a permanent
`occupied` with nobody home).

**Why (published sensor):** The firmware `movement_detected` latch never
fires, so the bridge derives the Motion binary_sensor from the `motion_score`
stream instead: it turns **on** the moment `motion_score` >= **Motion High
Threshold**, and turns **off** after `MOTION_DERIVED_HOLD_S` seconds (default
60 s) with no qualifying spike. **Motion Low Threshold** does not affect this
sensor — it only writes to the device NVM (kept for firmware/HomeKit parity).
Both thresholds and `motion_score` are 8-bit, range 0–255.

**Fix:** Enable real mesh presence in two steps:

1. In HA, enable the device's **Motion Score Reporting** switch
   (`enable_motion_score` — a `config`, disabled-by-default entity; enable it
   in the entity settings first to make it visible).
2. Enable the **Motion High Threshold** number entity (also disabled by
   default, 0–255 range) and tune it: sample the idle `motion_score` noise
   floor with scoring on, then set High above that floor so the sensor stays
   off when the space is empty. Raise `MOTION_DERIVED_HOLD_S` (env,
   default 60 s) if the sensor clears too eagerly between spikes.

The panel **faceplate** occupancy sensor is a separate subsystem — these steps
do not affect it.

---

## Advanced

### Panel load spikes / availability flaps `offline` (reconnect storm)

**Symptom:** `brilliant/<panel>/availability` flips `offline`/`online`
repeatedly; the journal floods with `Lost connection to peer` / `Backing off
after failed connection` lines (many per second); panel load climbs well above
~1.0 baseline — yet `systemctl is-active` still shows `active`.

**Why:** The panel bus server gets briefly saturated, drops the bridge's peer,
the lib auto-reconnects aggressively, and each reconnect's re-reconcile feeds
the load back — a self-reinforcing loop. The stale watchdog does not catch it:
every reconnect resets its push clock so the session never looks stale.

**Built-in fix:** The reconnect-storm breaker rebuilds the session (after a
supervisor backoff that gives the bus server a breather) once it reconnects
`RECONNECT_STORM_THRESHOLD` times within `RECONNECT_STORM_WINDOW_SECONDS`
(defaults: 20 reconnects / 60 s window).

**Confirm recovery:** Watch `brilliant/<panel>/availability` on the broker
return to `online` and the journal's reconnect rate drop.

**If it storms repeatedly:** The underlying cause is the panel's
switch-embedded stack being overloaded — compare `top`/`uptime` against a
healthy panel. The breaker only stops the bridge from amplifying the load; the
root issue is an operator/panel concern.

### Panel rebooted on its own (bus-health watchdog)

**Symptom:** A panel rebooted with nobody touching it, and its entities briefly
went unavailable.

**Why:** If you enabled the per-panel **Bus watchdog** switch, an independent
daemon reboots the panel when the Brilliant message bus wedges — the bridge can
no longer read the bus and only a reboot clears it — after the bus-liveness
heartbeat has been stale for `BUS_WATCHDOG_STALE_AFTER` (default 30 min), and
only while the bridge unit is still active and the gateway pings (a plain
network outage is left to the Wi-Fi watchdog, so the two never fight). Since
issue #87 it also requires `bus_confirmed`: the last session must have actually
reached the local-bus phase with a still-live writer (recorded in
`BUS_PHASE_FILE`), so a broker/DNS/TLS/auth or ledger startup failure — which
never reaches the bus — no longer counts as a wedge and cannot reboot a healthy
panel.

**After a partial upgrade or rollback:** the bridge (phase writer) and this
watchdog (phase reader) must move together. If you revert only one side, delete
the phase file so a stale `bus` marker can't be misread as confirmed:

```bash
rm -f /run/brilliant-mqtt/bus-phase
```

**Confirm it was the watchdog:** on the panel,

```bash
tail /var/brilliant-mqtt/bus-watchdog.log
```

a `— rebooting` line names the trigger. Reboots are rate-limited
(`BUS_WATCHDOG_REBOOT_COOLDOWN` / `_CAP` / `_WINDOW`) so it can't reboot-loop.

**If it reboots repeatedly:** the bus keeps wedging — capture
`bus-watchdog.log` plus `journalctl -u brilliant-mqtt` and open an issue. Full
settings in [CONFIGURATION.md → Bus-health watchdog](CONFIGURATION.md#bus-health-watchdog).

### Scene outbox quarantined (`outbox_quarantine` / `outbox_blocked`)

**Symptom:** Scene and mode entities go unavailable, and the retained
`brilliant/ha-control/v1/status/scene/<panel>` (and `.../mode/<panel>`) status
shows `"available": false` with reason `outbox_quarantine` or
`outbox_blocked`. Home Assistant refuses scene and mode commands while the
transport is reported offline. The panel itself stays online, and device
state, discovery and device commands keep working.

**Why:** The broker closed the MQTT connection every time one scene/mode
outbox frame was sent. That usually means an operator `max_packet_size` that
the frame exceeds. After 3 such disconnects in 3 different sessions spanning at
least a minute, the agent quarantines that record and halts the scene outbox,
so nothing is sent past it. `outbox_blocked` means the connection dropped right
after sending the record, before the session had any acknowledged QoS-1
publish, so nothing could be attributed. It is transient and practically
unreachable, because every session normally publishes a QoS-1 message first,
and it clears as soon as the record is delivered. Check the broker first. The bridge
meta `diag.outbox` object names the record (key, kind, size and sha256, never
the payload). The full contract is in
[issue-113-outbox-quarantine-contract.md](issue-113-outbox-quarantine-contract.md).

**Fix the broker first** (remove or raise `max_packet_size`). Then release or
discard the record on the panel. The tool refuses to run while the agent is
running:

```bash
ssh -o NumberOfPasswordPrompts=1 root@<panel>
systemctl stop brilliant-mqtt
set -a; . /etc/brilliant-mqtt.env; set +a
# Fleet release layout; legacy installs use /var/brilliant-mqtt/app:/var/brilliant-mqtt/vendor
export PYTHONPATH=/var/brilliant-mqtt/current/app:/var/brilliant-mqtt/current/vendor
/data/switch-embedded/env/bin/python3 -m brilliant_mqtt.outbox_admin list
# Either retry the record once the broker accepts it ...
/data/switch-embedded/env/bin/python3 -m brilliant_mqtt.outbox_admin release <key> <sha256>
# ... or drop it for good (an event also drops its dependent command results).
/data/switch-embedded/env/bin/python3 -m brilliant_mqtt.outbox_admin discard <key> <sha256>
systemctl start brilliant-mqtt
```

`<key>` and `<sha256>` come from the `list` output, and the hash must match.
The key is a bounded record digest; the full original identity appears only in
the local JSON-escaped `source_key` column. Listing works on readable read-only
storage. If a write reports unknown durability after rename, inspect `list`
again before deciding whether to retry: the action may already be visible.
Every release and discard is appended to `scene-watermarks.json.outbox-audit.log`
next to the state file, and either is refused if that audit entry cannot be
written. The
tool treats the agent as stopped only when `systemctl is-active brilliant-mqtt`
prints `inactive` or `failed` and no process runs `-m brilliant_mqtt`. If it
still refuses, check `systemctl status brilliant-mqtt` and
`pgrep -af 'brilliant_mqtt'`, and stop whatever is still running.

### Bridge broken after a panel firmware update

Firmware OTA replaces `/data/switch-embedded` — including the closed-source bus
libraries the bridge imports. If their API changed, the bridge can fail at
startup.

Re-run the read-only PoC smoke checks and re-validate before letting the rest
of the fleet update — see [reference/deployment.md](reference/deployment.md).

### Panel UI feels sluggish

The bridge unit is resource-capped (`MemoryMax`, `CPUQuota`, `Nice`) precisely
to prevent it from degrading the touchscreen. If the caps were edited, restore
them:

```bash
systemctl show brilliant-mqtt | grep -E 'Memory|CPU'
```

---

## Voice

> For the full voice setup guide, see [voice.md](voice.md).

### Voice satellite not discovered by HA

- The satellite advertises over zeroconf (`_esphomelib._tcp`). Confirm the
  panel and HA are on the same network segment (or that mDNS is forwarded
  between VLANs).
- Port **6053** (`VOICE_API_PORT`) must be reachable from HA to the panel.
  The integration opens this port in the panel firewall (`nftables`)
  automatically — if you deployed manually, verify it.
- Check that the satellite is running: `systemctl status brilliant-voice` on the
  panel.

### Wake word not detected

- Try a different wake word: `okay_nabu`, `hey_jarvis`, or `hey_mycroft` are
  bundled. Change it via the **Wake word** select entity on the panel's HA
  device page (the change restarts the satellite automatically).
- Confirm the satellite shows **Connected** in HA (*Settings → Voice assistants
  → [your pipeline] → Satellite*). If it shows Disconnected, see
  [satellite not discovered](#voice-satellite-not-discovered-by-ha) above.

### No TTS audio / "panel can't reach HA"

The panel must be able to reach your HA host to download TTS audio. If the
panel is on an IoT VLAN with restricted DNS, set `VOICE_HA_HOST` in
`/etc/brilliant-voice.env`:

```
VOICE_HA_HOST=homeassistant.local=10.0.0.5
```

Format: `hostname=ip`. This adds an `/etc/hosts` entry on the panel so the
satellite can reach HA's TTS endpoint. The HA integration writes this for you
when you set **Home Assistant host override** during onboarding.

### `voice_missing` repair issue in HA

This issue is raised when voice is enabled for a panel but the voice payload is
not running. Press **Repair** in HA — the integration re-downloads the release
asset from GitHub and re-deploys it over SSH. The GitHub release asset must
exist for the installed version of brilliant-mqtt; if you are running from
source or a dev build, deploy the payload manually per
[deploy/voice/README.md](../deploy/voice/README.md).

---

## Cleanup

### Removing a panel's entities from HA

Discovery topics are retained — they must be explicitly cleared. Publish an
**empty retained payload** to each
`homeassistant/<component>/<unique_id>/config` topic, then stop the unit.
HA removes the entities on the next restart or after the discovery timeout.

---

## Getting Help

Open an issue at <https://github.com/joyfulhouse/brilliant-mqtt/issues> with
logs and reproduction steps.
