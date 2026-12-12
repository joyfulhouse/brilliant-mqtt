# diyHue as a local Brilliant ↔ Home Assistant control path

**Status:** proven end-to-end on production, 2026-07-18.
**What it gives you:** a Brilliant panel's own **native Hue integration** controls
Home-Assistant-managed lights (Tuya, WiZ, anything HA drives) — a wall slider →
real bulb, **fully local, no SmartThings, no cloud.**

This is the path that finally works after the SmartThings-virtual-dimmer,
Virtual-Control, and physical-Control-mirror approaches each hit a wall (see
[slider-bridge-feasibility.md](slider-bridge-feasibility.md),
[virtual-control-runtime-contract.md](virtual-control-runtime-contract.md)).
The durability automation for it ships as the **Hue CA recovery** integration
component — see [CONFIGURATION.md → Hue CA recovery](../CONFIGURATION.md#hue-ca-recovery).

---

## The idea in one picture

```
 Wall slider ─▶ Brilliant panel's native Hue client (per-home, leader-elected)
                          │  HTTPS Hue API v1, TLS pinned
                          ▼
        diyHue  (Hue-bridge emulator, in k3s on the IoT VLAN, <diyhue-vip>)
                          │  Home Assistant WebSocket
                          ▼
                 Home Assistant ─▶ Tuya / WiZ / any HA-driven bulb
```

The panel already speaks Hue. diyHue makes Home Assistant *look like* a Hue
bridge. Point one at the other and the panel controls HA lights natively.

## Why it works (the key facts)

| Fact | Why it matters |
|---|---|
| **The panel is a Hue API v1 *polling* client** (`/api/<user>/lights\|groups\|config`, PUT `/state`). No `clip/v2`, no SSE, no `hue-application-key` in its binaries. | diyHue's weakest area (its rickety SSE eventstream) is irrelevant. diyHue's most complete surface — v1 REST — is exactly what the panel uses. |
| The Hue integration is **home-wide, hosted by one elected panel** (the "leader"), not per-panel. | Enumerated Hue lights become home-wide peripherals any panel can bind a slider to. But the leader can **move** — see [Leadership moves](#leadership-moves). |
| The panel **pins** its Hue trust to a bundled CA file, not the OS store, and does **real chain validation**. | A stock diyHue self-signed cert is rejected. The fix targets that one file — see [Trust](#trust-the-cert-wall). |
| Home-wide config (the paired-bridge credential) lives in **`/var`** (OTA-persistent, home-synced). | Only the CA (in `/data`) is lost on a firmware OTA. Recovery is CA-only. |

## Three walls, and how each is handled

Prior attempts (including HA's `emulated_hue` and stock diyHue) failed at one of
these. All three are handled:

1. **Discovery** — Brilliant switched Hue discovery to **mDNS** (`_hue._tcp.local.`);
   `emulated_hue` (UPnP only) is never seen. diyHue *does* advertise mDNS, but we
   don't rely on it: we **inject the paired credential directly** (below), which
   also skips the link-button pairing.
2. **Pairing** — the paired-bridge state is a writable **type-25 config
   peripheral** (`hue_bridge_configuration`) on the home's
   `configuration_virtual_device`. We write a `HueBridgeCredential`
   (`ip_address`, `username`, `bridge_name`) keyed by bridge id — the panel then
   treats diyHue as an already-paired bridge.
3. **Trust (the cert wall)** — see next section.

### Trust (the cert wall)

The panel builds its Hue HTTP client with
`ssl.create_default_context(cafile=…/lib/certs/hue-bridge-ca-certs.pem)` — a
**pinned** two-anchor bundle (Philips `root-bridge` + Signify `Hue Root CA 01`),
`verify_mode=CERT_REQUIRED`, connecting by IP with `check_hostname` off. A
stock diyHue self-signed leaf fails chain validation (this is the "SSL-Error"
behind diyHue issues #322/#339 and every prior attempt).

**Fix — with root on the panel, append your own CA to that specific file:**

- Generate an operator CA; sign an **EC P-256** leaf (diyHue's server ciphers
  are ECDSA-only) with `CN=<bridgeid>`, SAN = the diyHue IP.
- Drop that leaf into diyHue's replaceable `cert.pem`.
- **Append the CA public cert to the panel's pinned bundle** (matched by
  **DER SHA-256 fingerprint**, never CN). The panel's own SSL context then
  validates diyHue and returns `200`.

> The OS trust store is irrelevant — `update-ca-certificates` does nothing here.
> Only the pinned bundle file matters.

## Deployment (this fleet)

| Piece | Where |
|---|---|
| **diyHue** | k3s app `diyhue` (GitOps, in the operator's private infra repo), image `diyhue/core:latest`, HA-WebSocket backend, our-CA leaf seeded as `cert.pem` (SealedSecret). |
| **Reachability** | On the **IoT VLAN** (`<iot-vlan-subnet>`) so the Brilliant panels reach it same-subnet with **no inter-VLAN firewall rule**. A k3s node carries a netplan leg on the IoT VLAN (`<node-iface>.<vlan-id>`); a MetalLB **L2-only** pool announces a VIP on the IoT VLAN (`<diyhue-vip>`) through it, via a dedicated IP pool + L2 advertisement. |
| **Panel trust** | Operator CA appended to **every** bridged panel's `hue-bridge-ca-certs.pem` (leadership moves — all panels need it). |
| **Credential** | One `HueBridgeCredential` (diyHue IP + a diyHue API username) injected into the home-wide `hue_bridge_configuration`. |
| **Durability** | The **Hue CA recovery** agent component re-appends the CA + restarts the Hue coordinator after every OTA — see below. |

## Exposing HA lights to the panel

diyHue only **state-syncs** (and therefore lets the panel control) HA entities it
is told to include. Two independent things must both be true:

1. **The light exists in diyHue** — either auto-imported (tagged, see #2) or
   added via `lights.discover.addNewLight(model, name, "homeassistant_ws",
   {"entity_id": "light.x"})`.
2. **The HA entity carries the include tag** — `diyhue: include` in HA's
   `configuration.yaml` under `homeassistant: → customize:`. **Without the tag a
   light populates onto the panel but stays `reachable=False` / panel `status=0`
   and the panel drops its commands.** (`homeAssistantIncludeByDefault: true`
   would import *all* ~400 HA lights — don't.)

```yaml
# HA configuration.yaml
homeassistant:
  customize:
    light.backyard_lamp_1:
      diyhue: include
```

Apply with the `homeassistant.reload_core_config` service (no restart), then a
diyHue pod restart forces a full state sync (it does **not** duplicate
already-served lights). See the [runbook](#operational-runbook).

### Which HA domains work

diyHue's HA-WebSocket backend only maps two HA domains — **`light.`** and
**`switch.`** — and builds each device from its `supported_color_modes`
(anything else is skipped with "unknown model id"). Consequences:

- **`light.`** → a Hue light (dim/color/temp per the light's capabilities).
- **`switch.`** → an on/off Hue light — so any HA switch is drivable from the wall.
- **`cover.` / `climate.` / `fan.` / `lock.` / `media_player.`** → **not exposed
  at all.** To surface one, wrap it in a **template `light`** (e.g. brightness →
  cover position, on/off → open/close) or a template `switch`, and tag *that*
  entity. It appears on the panel as a light tile. *(Proven: `light` + grouped
  lights. The template-cover variant is expected to work but is unverified here.)*

## Leadership moves

The Brilliant Hue integration is hosted by one **elected** panel. It re-elects
on disruption (e.g. a diyHue pod restart) — observed moving across three panels
across a session. Consequences:

- The **CA must be on every bridged panel**, not just the current leader.
- After a leader move, the new leader's coordinator must (re)connect to diyHue;
  it will, because it already trusts diyHue (CA is fleet-wide).
- To find the current leader: read the `owner` field of the type-25
  `hue_bridge_configuration` peripheral (a device id) and map it to a panel via
  `/var/device_variables/device_id`. **Panel DNS names ≠ Brilliant display
  names** — map explicitly.

## Durability across OTA — the Hue CA recovery component

A firmware OTA wipes **both** `/data` (the CA bundle) and `/etc/systemd/system/`
(units). The agent's code, staged units, and injected CA survive in `/var`. The
**Hue CA recovery** component (`brilliant_hue_ca`) closes the loop:

- A systemd **timer** oneshot (`OnBootSec` ≈ 2 min after boot + every ≈ 15 min):
  locate the pinned bundle → if our CA (by DER fingerprint) is missing, re-append
  it → restart the local Hue coordinator **only if one is running here**
  (leader-agnostic; steady state is a no-op).
- The integration **re-lays the units + re-enables the timer** after an OTA in
  both panel-repair paths — otherwise the hook would be inert after the very
  update it targets.
- Off by default; enable on **all** bridged panels with the operator CA PEM.
  Full setup: [CONFIGURATION.md → Hue CA recovery](../CONFIGURATION.md#hue-ca-recovery).

## What's proven vs. what's operational

- **Proven end-to-end:** panel → diyHue (TLS via our CA) → HA → real bulb, both
  shed and backyard lamps; on/off exact.
- **State reflection:** The original 10 s poll observation had no documented
  measurement method. In default mode, diyHue sleeps 10 s after refreshing
  lights, then waits up to another 300 s depending on recent Hue API activity.
  Polling the API to measure reflection can shorten that wait. The panel's own
  polling cadence and display latency remain unmeasured. Neither interval
  establishes command latency. See the
  [measure-first event-reflection proposal](diyhue-event-reflection-proposal.md)
  for conditional predictions, the shorter-poll comparator, and separate upstream
  qualification. Upstream diyHue now has an **opt-in event-reflection mode**
  (`homeAssistantEventReflection: true`, HTTPS to HA required; diyHue#1147). It
  reflects HA events straight into the served cache, with a 60 s full-read repair.
  The default mode is unchanged. Its gaps, the live measurement, and the remaining
  benchmarks are in the
  [status update](diyhue-event-reflection-proposal.md#status-update-upstream-candidate-merged-2026-10).
  No physical slider latency fix is claimed. Brightness is approximate
  (intensity 0–1000 ↔ HA 0–255, localtuya calibration slop); on/off is exact.

### Offline reflection timing for #153

Replay the [synthetic trace](../../tests/fixtures/diyhue_reflection.csv) from
the repository root. The [analyzer](../../tools/diyhue_reflection.py) reads
standard input and prints aggregate JSON. It makes no requests and leaves
both diyHue polling paths unchanged.

```sh
uv run --offline --frozen python -m tools.diyhue_reflection \
  --end-ms 2000 --timeout-ms 1000 --stages arrival cache api read display settled \
  < tests/fixtures/diyhue_reflection.csv
```

The fixture has four HA changes on two lights. One change is superseded
before an API match, leaving three API samples: two matches at 250 ms
each and one still pending at the end. The first display match takes
425 ms. A regression invalidates the first settlement, so the retained
settlement takes 700 ms. All times are invented.

For an independently collected trace, use one synchronized observation
window per mode and panel. Supply only stages covered throughout the window.
Keep raw observations private. Use at most 50,000 headerless rows in time
order (file order breaks ties), each containing
`elapsed_ms,light_number,stage,change_number`. Times are nonnegative integer
milliseconds from a common origin. Use positive local light numbers and
strictly increasing change numbers per light, each up to nine digits.

| Stage | Observation |
|---|---|
| `ha` | Authoritative HA change, starts the clock for every stage |
| `arrival` | HA event received at diyHue |
| `cache` | Matching commit to the served Hue cache |
| `api` | Observer's Hue v1 response |
| `read` | Native panel v1 read, one row per tracked light in the response |
| `display` | Independently observed native panel display |
| `settled` | Explicit confirmation under a predeclared stability rule, after a matching display |

Correlate observations before replay. Use the HA change number only for a
verified match of mapped value and availability. Every positive reference
must name an earlier `ha` row for that light. A delayed observation may
refer to a superseded change, but not to a skipped number. Use zero for a
mismatch or pre-window state. Keep mismatches to capture panel read intervals and
display regressions. Exclude ambiguous traces from qualification, including
repeated values that cannot be attributed reliably. The tool cannot verify
clock alignment, matching, coverage or the stability rule.

Each stage keeps its first match through the inclusive timeout. An observed
display regression clears settlement while preserving first display time.
Unmatched changes count as superseded if replaced on the same light before
the deadline, timed out once the deadline passes, or unresolved if the
window ends early. Each stage reports its own coalesced denominator:
`samples = events - superseded = matches + timeouts + unresolved`.
Median, nearest-rank p95 and maximum use matches only. Read intervals
pool consecutive reads per light, including mismatches.
Empty distributions have null timings. Omitted stages remain unmeasured.

The [recorded event-mode result](https://github.com/joyfulhouse/brilliant-mqtt/issues/153#issuecomment-6432242990)
is 136/136 API samples from 187 HA events, not a trace to replay. The
[legacy windows](../live-issue-investigation-2026-10-23.md#153-deployed-upstream-reflection-behavior)
had no eligible changes. Zero samples give no latency estimate or speedup.

Use identical rules and comparable workloads in both modes. Record clock
uncertainty, coverage and sampling cadence separately. Observer GETs can
accelerate the default refresh loop, so keep active and idle runs separate.
See the [remaining qualification work](diyhue-event-reflection-proposal.md#remaining-work-in-order).

## Operational runbook

**Pair diyHue with the panels (one-time — the link button does NOT work)**

The panel's built-in *Add Philips Hue* flow will **not** complete against diyHue
even once the CA is trusted — it hangs on "searching / press the button" (mDNS +
link-button pairing don't land). You **register diyHue manually** by injecting the
credential into the bus, which is what actually pairs it:

1. Confirm the CA is appended on every panel (leadership moves) and diyHue serves
   a matching EC leaf — see [Trust (the cert wall)](#trust-the-cert-wall).
2. On the current owner (find it below), write a `HueBridgeCredential`
   (diyHue IP + a diyHue API username, keyed by bridge id) into the type-25
   `hue_bridge_configuration` — same encode + `request_set_variables_in_peripheral`
   write shown under [Recover a stuck bridge](#operational-runbook).
3. Restart the coordinator (`touch …/hue_bridge_peripherals.ini`). The panel now
   treats diyHue as a paired bridge and enumerates the included HA lights.

**Add an HA light to the panel**
1. Tag the entity in HA `configuration.yaml` (`diyhue: include`), `ha core check`,
   then `homeassistant.reload_core_config`; verify the attr via `/api/states/<e>`.
2. Add it to diyHue (`addNewLight … "homeassistant_ws" {"entity_id": …}` in the
   pod) **or** rely on auto-import for tagged entities.
3. Restart the diyHue pod (deterministic full state sync; no duplicates).
4. Restart the **current leader's** Hue coordinator: `touch
   /var/run/brilliant/processes/hue_bridge_peripherals.ini`.
5. Verify: the light shows `status=1` on the `hue_bridge` device and a bus set of
   its `on`/`intensity` drives the HA entity.

**Recover a stuck / grayed-out bridge (empty credentials)**

*Symptom:* the panel shows the Hue bridge **grayed out with "0 configured
devices"**, and the *Add Philips Hue* flow hangs on "searching / press the
button". Cause: **removing + re-adding the Hue integration on the panel empties
the credential map** — the type-25 config peripheral survives but its
`credentials` map is cleared, so the panel has no username to authenticate with
and the UI re-pair never lands.

1. **Confirm it** — on the current owner, dump the type-25
   `hue_bridge_configuration` peripheral. `credentials = DQABCwwAAAAAAA==` is an
   **empty thrift map** (zero credentials); there is no `hue_bridge` device and
   no type-27 light peripherals. That is the stuck state.
2. **Re-inject the credential (do NOT rely on the UI re-pair).** The value is a
   base64 `HueBridgeCredentials{1: map<bridgeid, HueBridgeCredential{1:ip, 2:username,
   3:attempting_auth, 4:bridge_name}>}` thrift blob (the panel's own thrift codec
   is broken on py3 → hand-encode the TBinaryProtocol; **validate by reproducing
   the empty-map `DQABCwwAAAAAAA==` byte-for-byte first**). Write it on the owner:
   ```python
   await obs.request_set_variables_in_peripheral(
       "hue_bridge_configuration", {"credentials": BLOB},
       device_id="configuration_virtual_device")
   ```
3. **Restart the coordinator** — `touch /var/run/brilliant/processes/hue_bridge_peripherals.ini`.
4. **Verify** — within ~20 s the `hue_bridge` device reappears with the type-27
   lights (each with its `thirdparty_display_name`), and diyHue logs show
   authenticated `GET /lights`,`/groups`,`/scenes` returning **200**.

**Assign lights to rooms**

Freshly enumerated hue lights have an **empty `room_assignment`**
(`DwABCwAAAAAA`) → they appear under **no room** on the panel. Assign each:

1. Read the room catalog — deserialize `home_configuration.rooms` (`Rooms` via
   `lib.serialization.deserialize`) into `{room_id: name}`.
2. Encode `RoomAssignment{1: list<string> room_ids}` as a base64 thrift string —
   one room id per light. **Validate the encoder against a known physical light's
   `room_assignment` value first.**
3. Write it (external base64-string write; **first arg is the light's diyHue
   uniqueid**, e.g. `00:17:88:01:00:XX:XX:XX-0B`, not `"hue_bridge"`):
   ```python
   await obs.request_set_variables_in_peripheral(
       light_uniqueid, {"room_assignment": BLOB}, device_id="hue_bridge")
   ```
4. **No coordinator restart needed** — panels pick it up on their next poll.
   Assignment is home-wide, so every panel files the light into the same room.

**Find the current leader** — read the `owner` field of the type-25
`hue_bridge_configuration`; map the device id to a panel IP via each panel's
`/var/device_variables/device_id`.

**Teardown** — `kubectl delete ns diyhue`; revert the MetalLB IoT pool and L2
advertisement + the node's IoT VLAN netplan leg; restore each panel's
`hue-bridge-ca-certs.pem.orig`; remove the diyHue credential from the type-25
config.

## Deep dive

The full research record — firmware evidence, the /tmp TLS proofs, the
credential-injection thrift encoding, the leader-move incident, and the k8s/VLAN
buildout — is the operator-local report
`docs/claude/2026-07-18-diyhue-local-control-findings.md`.
