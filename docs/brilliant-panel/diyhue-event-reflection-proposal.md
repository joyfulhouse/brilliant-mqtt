# Proposal to diyHue: measure before adding event-driven HA state reflection

## Status update: upstream candidate merged (2026-10)

The upstream diyHue project merged an opt-in implementation of this proposal on
2026-10-23: [diyhue/diyHue#1147](https://github.com/diyhue/diyHue/pull/1147)
(merge commit `e7a1890`), "Home Assistant: add opt-in event reflection review
candidate". A follow-up, [diyhue/diyHue#1155](https://github.com/diyhue/diyHue/pull/1155)
(merge commit `673b0e2`), makes the HA WebSocket client wait for `auth_ok` before
it sends commands. Upstream documents the feature as off by default, in
`docs/homeassistant-event-reflection.md`. This section records what the merged
code changes and what is still open. The original proposal below is kept
unchanged as the review record.

### Who owns each part of the path

| Path | Owner and behavior |
|---|---|
| Panel → diyHue → HA (command) | diyHue forwards the command to HA immediately. It is not polled. |
| HA → diyHue cached state, **default mode** | HA events update an intermediate dict. The lights that diyHue serves to Hue clients are refreshed by `stateFetch.syncWithLights`: a sequential refresh of every light, a 10 s sleep, then up to 300 one-second waits. Recent Hue API activity (any API user seen in the last 2 s) cuts the wait short. |
| HA → diyHue cached state, **event mode** | `homeAssistantEventReflection: true` in diyHue's Home Assistant config. It requires HTTPS to HA (`homeAssistantUseHttps: true`, verified TLS) and an HA token that upstream asks to be a separate one. HA events are reduced directly into the served cache, and a full `get_states` read every 60 s repairs it permanently. `syncWithLights` skips HA-backed lights in this mode. |
| diyHue → panel (display) | The panel firmware polls diyHue on its own cadence, *P*. Nothing in this repo or upstream can change *P*. |

brilliant-mqtt owns none of the reflection path. Its only Hue code is the CA
recovery oneshot, [src/brilliant_hue_ca/](../../src/brilliant_hue_ca/), which
keeps the panels' Hue trust in place across firmware OTAs.

### Proposal requirements vs. the upstream implementation

| Proposal requirement | Upstream (#1147) |
|---|---|
| Ordering and concurrency (event and read application serialized; stale sessions fenced) | **Implemented** |
| A full baseline on every reconnect, before commands are allowed | **Implemented** |
| `unavailable` ≠ off (last-known state kept, `reachable: false`) | **Implemented** |
| A bounded, permanent repair poll (full read every 60 s) | **Implemented** |
| Separate authentication boundary (verified TLS required; plaintext rejected) | **Implemented** |
| Removed entities | **Partial.** A removed or excluded entity becomes an unreachable, command-blocked Hue object. It is not deleted or recreated. |
| Inventory, mapping and capability reconciliation | **Not implemented.** Only existing mappings are covered. |
| Whole-frame byte bounds | **Not implemented.** `get_states` still returns HA's whole inventory, and the frame parser is not bounded. |
| Live credential rotation / revocation | **Operational rotation/revocation unqualified.** Configured outbound token/host/port/CA-path changes replace the session and fence old callbacks/results; the replacement requires authentication and a fresh baseline ([upstream contract](https://github.com/diyhue/diyHue/blob/673b0e2386e128fd53578f7aadc07cf6fa0f8bfe/docs/homeassistant-event-reflection.md)). |
| Same-cut parity between the event cache and a full read | **Inconclusive.** HA's `get_states` has no global revision, so no read can prove a source-wide cut. |

### Evidence so far

- **Upstream synthetic replay.** The PR runs its real reducer through burst,
  drop, reorder, delayed-snapshot, reconnect and removal scenarios. It is
  fixture-only: no live HA, panel or light.
- **Live event-mode measurement** ([#153 comment](https://github.com/joyfulhouse/brilliant-mqtt/issues/153#issuecomment-6432242990),
  2026-10-26/27). Over three hours on diyHue `673b0e2`, an observer sent no
  commands. It polled the Hue v1 API every 0.25 s after natural HA on/off or
  brightness changes. The 187 HA events were coalesced into 136 distinct
  samples across 7 of 10 mapped lights. All 136 matched, with no timeouts or
  restarts. Delay from HA event to first observed API match was median 0.13 s,
  p95 0.26 s and max 0.93 s. The 0.25 s sampling interval limits precision.
  This measures API visibility. Benchmark A's internal cache commit time
  remains unmeasured.
- **No like-for-like legacy baseline.** The
  [earlier default-mode observation](../live-issue-investigation-2026-10-23.md#153-deployed-upstream-reflection-behavior)
  saw no qualifying changes in either window. Neither the 10 s sleep nor
  those empty windows establish a speedup.
- **Benchmark B (panel display) has not been run.** The measurement stops at
  diyHue's Hue API.

### Remaining work, in order

1. Run Benchmark A in both modes on the same mapped lights. Record cache
   commits and first observed API matches separately. For the API comparison,
   match the build, workload, observation window, 0.25 s GET cadence, per-light
   coalescing and timeout rules. If the original rules cannot be recovered,
   repeat both runs with the same documented rules. Report raw events,
   coalesced samples, matches, timeouts and unresolved samples separately.

   **The observer can shorten the legacy wait.** Its GETs count as recent
   Hue API activity. Label this comparison as active-client behavior. For
   idle behavior, observe cache commits without issuing probe GETs and
   record other client activity. Keep idle results separate. See the
   [benchmark definitions](#two-separate-benchmarks-to-define-and-run-upstream).
2. Measure the panel poll cadence *P*, then run Benchmark B with event mode on
   and off.
3. Decide whether to run event mode in production, given the gaps above. A newly
   added light must first go through the existing mapping/discovery path,
   because event mode does not create mappings.
4. Gaps in the implementation belong upstream, not in brilliant-mqtt.

Issue #153 stays open until steps 1–3 are recorded.

## Original proposal (review record)


Refs #153. Addressed to the maintainers of the owning upstream project,
[github.com/diyhue/diyHue](https://github.com/diyhue/diyHue).

For a native Brilliant Hue client, displayed lag has two distinct waiting terms:
**diyHue state reflection and firmware-owned panel polling**. Event-driven
reflection can remove only the first. The panel's own polling cadence is
undocumented, so the achievable display benefit is currently unknown. The
recommendation is **measure first**, with tightening the existing diyHue poll as
the cheap comparator; an event-driven redesign is not the immediate action.

This is a documentation-only proposal for upstream consideration. It adds no
bridge runtime to brilliant-mqtt, no dependency, and no benchmark code. An upstream
implementation remains a separate qualification. Merging this documentation
claims neither a runtime fix, infrastructure recovery, nor closure of issue #153.
No synchronized physical slider qualification or latency measurement was performed,
and no physical slider latency fix is claimed.

## Evidence and uncertainty

The citations below refer to the brilliant-mqtt repository, not to diyHue source.
They establish the observed integration context and a local design precedent;
they do not establish an upstream implementation owner below the project level.

| Evidence | What it supports | What remains unknown |
|---|---|---|
| [docs/brilliant-panel/diyhue-bridge.md:162](diyhue-bridge.md#L162) | The integration record is the provenance of the only reflection-path timing recorded here; its measurement method is undocumented. | Apply that record's qualification before using the observation as a baseline or comparator; the running deployment still needs measurement. |
| [docs/brilliant-panel/diyhue-bridge.md:36](diyhue-bridge.md#L36) | The native panel is a Hue API v1 polling client. | Its polling interval, scheduling, and idle/active behavior are undocumented here. Changing diyHue reflection does not change that firmware-owned cadence. |
| [docs/brilliant-panel/diyhue-bridge.md:97](diyhue-bridge.md#L97) | A missing inclusion tag leaves the light unreachable in the documented integration. | This establishes **missing-tag unreachability only**. It does not establish a translation of HA `unavailable` into Hue `reachable`; that is a design decision proposed below. |
| [docs/reference/poc-findings.md:238](../reference/poc-findings.md#L238) | A **Brilliant bus** notification stream stopped delivering while its notification-fed mirror became stale. | This is a transferable caution about silent divergence, **not verified evidence of a diyHue or HA WebSocket failure**. It does not establish an upstream failure rate or timing. |

Activity-dependent waits, idle synchronization, and command-forwarding latency
remain unmeasured and require their own traces. A claim of worthwhile display gain
needs a measured panel-poll term, a baseline, and a declared acceptance criterion.

### Live local design precedent, retired deployment

[src/brilliant_ha_mirror/ha_client.py:226](../../src/brilliant_ha_mirror/ha_client.py#L226)
contains authenticated HA event subscription, and
[src/brilliant_ha_mirror/ha_client.py:275](../../src/brilliant_ha_mirror/ha_client.py#L275)
contains registry/state reads. This is **live, mypy-covered source code**, not dead
or retired code: the package remains in the wheel
([pyproject.toml:74](../../pyproject.toml#L74)) and under the strict `src` mypy gate
([pyproject.toml:44](../../pyproject.toml#L44)); the narrow framework exception
names the hosting adapter, not the HA client
([pyproject.toml:59](../../pyproject.toml#L59)).
Only the old **deployment** path is retired
([docs/ha-mirror.md:222](../ha-mirror.md#L222)), and the architecture documents
cleanup of those experiments
([docs/ARCHITECTURE.md:56](../ARCHITECTURE.md#L56)). Use this as a design precedent,
not a deployment recommendation or a complete implementation: its parser ignores
a removed state ([src/brilliant_ha_mirror/ha_client.py:162](../../src/brilliant_ha_mirror/ha_client.py#L162)),
whereas this proposal requires an explicit tombstone.

## Conditional latency model and the cheaper comparator

Let `D` be the diyHue reflection polling period and `P` the firmware-owned native
panel polling period. **Both `D` and `P` are free parameters to be measured**;
neither has a verified value here. Assuming **independent uniform phases and
negligible service time**, mean displayed delay is `D/2 + P/2`. Transport, processing, and rendering
overheads are neglected in this model and must be measured in real qualification.
Ideal events set the modeled upstream waiting term to zero; they do not assert
zero real event-delivery cost.

Every delay cell is a **CONDITIONAL PREDICTION**, not a measured display gain.
The illustrative `D` and `P` values below are scenarios, not verified deployment timings.

| Panel period, free parameter | 10 s polling | 2 s polling | Ideal events |
|---|---|---|---|
| P = 2 s | 6 s (CONDITIONAL PREDICTION) | 2 s (CONDITIONAL PREDICTION) | 1 s (CONDITIONAL PREDICTION) |
| P = 10 s | 10 s (CONDITIONAL PREDICTION) | 6 s (CONDITIONAL PREDICTION) | 5 s (CONDITIONAL PREDICTION) |
| P = 60 s | 35 s (CONDITIONAL PREDICTION) | 31 s (CONDITIONAL PREDICTION) | 30 s (CONDITIONAL PREDICTION) |

**At D = 10 s and P = 60 s, the entire event-driven redesign moves the conditional
mean from 35 s to 30 s, roughly 14% of displayed delay.** It does not remove the
firmware's remaining wait. Under these same assumptions, tightening diyHue polling
from 10 s to 2 s removes about **80% of the
mean upstream polling wait (`D/2`) only**, not 80% of displayed latency (5 s to 1 s
upstream); ideal events save roughly **one further second**. These are analytical
consequences, not measured improvements or claims that the proposed poll period
is supported or safe for a particular deployment.

**CONDITIONAL PREDICTION: worst-case polling wait is bounded by `D + P`, about 70 s at `D = 10 s`, `P = 60 s`, under the same negligible-service assumptions; real tails remain unmeasured.**

Measure `D`, `P`, and both latency paths below before deciding whether that
incremental benefit justifies the event path's ordering, authentication, and recovery costs.
Compare the current poll with a separately approved shorter poll before proposing
a default change. A sweep of this formula would not discover `P` or add a distinct
falsifiable prediction, so this proposal deliberately supplies the table rather
than a synthetic benchmark implementation.

An alternative remains a hard-capped, stdlib-only Python 3.10 deterministic sweep:
**fewer than 300 lines, no I/O, and no reimplementation**, motivated by the unknown
panel-poll term. **Measured traces exposing phase-locking, bursts, or tail behavior
that a mean calculation cannot represent** would justify upstream replay tests
and revisiting the analytical-only choice. No such traces or benchmark were
produced here.

## Proposed upstream contract, conditional on measured benefit

The smallest reviewable upstream change would be an additive, configuration-gated
HA state-subscription input into the **existing served Hue cache**, **off by
default**. Preserve the existing v1 REST surface and client compatibility. Keep
one served-cache write path: events and polls submit candidates to the same
per-entity writer, rather than becoming competing cache owners. This proposal
names **github.com/diyhue/diyHue as the owning project only**; this repository does
not establish a responsible upstream module, file, or class.

### Ordering and concurrency

Use an ordered mailbox/reducer per entity, coalescing a burst to its newest state
and preserving a **single-writer-per-entity invariant**. Value, availability,
membership, and deletion changes must participate in that ordering; a tombstone
cannot be discarded just because it carries no ordinary state value. Bound
pending work and treat overflow or ambiguous ordering as a resynchronization
condition, not permission to publish an arbitrary partial result.

Each session/reconcile has an epoch, and each entity update has a generation.
Record the epoch and relevant generation when an authoritative poll starts. A
result may commit only if those guards still permit it: a **stale in-flight poll
must never overwrite a newer event**, resurrect a tombstone, or restore an old
mapping. Fence results and callbacks from an earlier session even if cancellation
arrives late. Do not treat local receipt order across connections as authoritative
source order. The implementation must demonstrate a baseline/event cutover that
cannot replay older values; if ordering cannot be established, remain in resync
and use the shared bounded reconciliation path.

Polling repairs divergence; an event stream alone does not. Silent divergence
would make this change worse than the current polling design, even if the common
case updates faster.

### Full reconciliation on every reconnect

Every reconnect, including one following credential rotation or a reader restart,
must establish a **full authoritative baseline before resuming event mode**.
Never resume mid-stream under an assumption that HA retained missed events. Cover
all of inventory, inclusion, mappings, capabilities, values, availability, and
deletions; reconciling only values of already-known lights is insufficient.

Use jittered backoff and single-flight collapse of concurrent reconnect requests.
Reconnect, periodic, and watchdog reconciliation share in-flight reads and a retry
budget so a burst of clients or errors cannot multiply HA work. Upstream must
choose and record finite read/concurrency/retry and reconnect-storm bounds before
qualification; their safe values are unmeasured here. Exhausting a budget keeps
the system in bounded recovery rather than opening another independent loop.

Serve last-known cache state during resync through the unchanged v1 surface,
without claiming it is fresh or treating it as physical confirmation. A cache
miss must **never trigger an individual backing read**. Missing inventory is
handled by the shared full reconcile, not a per-client or per-entity read storm.
Buffer/coalesce new-epoch events during the baseline and apply them only through
the guarded cutover. A partial/failed baseline must not promote event mode or
interpret an incomplete inventory response as authoritative deletions.

### Unavailable is not removed

These are proposed upstream semantics, not a mapping verified in this repository:

| Authoritative input | Proposed served-cache behavior |
|---|---|
| HA entity becomes `unavailable` | Retain the Hue object and last-known value, but explicitly mark it unreachable. Do not synthesize `off` or present an unroutable target as available. |
| Entity is removed, including `new_state=null` | Commit an explicit tombstone/deletion through the ordered writer. Fence stale values and stop accepting commands to the removed mapping; do not leave a zombie light accepting unroutable commands. |
| Inclusion or mapping is removed by a complete authoritative reconcile | Remove the served membership/mapping explicitly, with the same tombstone and stale-result guards. Absence from a partial read is insufficient. |
| Entity becomes available again or is authoritatively re-created | Restore only the current authoritative value, availability, and mapping under the current epoch/generation. Do not replay a pre-removal cached command. |

Neither unavailability nor removal means `off`. Preserve v1 compatibility while
testing these transitions explicitly. The missing-tag evidence cited earlier
does not decide HA-unavailability translation; maintainers must review and
qualify this proposed behavior.

### Bounded polling remains permanent

Keep a slow **full-sync poll as a permanent floor**, even when events appear
healthy. Authoritative polling/reconciliation is the **only divergence repair**;
the event path accelerates reflection but cannot establish completeness. This
floor is not a transitional mechanism to remove after rollout.

On a dead-stream watchdog condition, tighten the bounded poll within the shared
HA read/retry budget and remain in polling/recovery mode. Resume event mode only
after a successful full reconcile. The watchdog must distinguish transport or
reader failure from ordinary inactivity: **a quiet stream proves nothing**, and
socket liveness alone does not prove complete state delivery. Periodic comparison
with authoritative state remains necessary even when no watchdog trips. Poll and
watchdog periods are upstream tuning decisions to be measured against HA load,
not invented defaults in this proposal.

### Authentication is a separate boundary

Authenticate the outbound HA subscription separately from inbound Hue access.
Require TLS with certificate verification for that outbound subscription.
Do not reuse Hue client credentials as HA authorization or expose HA credentials
in served Hue objects, requests, logs, traces, or error payloads. Store HA access
material in the operator's supported secret store or restricted configuration,
with access limited to the upstream service. Preserve the existing inbound Hue
authentication contract and v1 client behavior.
Record the credential-leak discovery route, named revocation owner, and measured discovery-to-revocation time during approved qualification; it remains unmeasured here.

Credential rotation must replace the outbound session, fence the old session's
callbacks/results with a new epoch, authenticate using the replacement material,
and complete the full baseline before enabling events. An authentication failure
must not bypass verification or erase the cache; use bounded retry/backoff and
the documented operator recovery path. Invalid credentials can prevent polling
as well, so flag-off does not by itself repair HA authorization.

Replay and ordering are handled by **baseline-on-reconnect plus epoch/generation
guards**, not by assuming event replay across sessions. Qualify rotation,
revocation, reconnect overlap, and stale callbacks independently from inbound Hue
authentication. No credentials or production endpoints belong in public evidence.

## Two separate benchmarks to define and run upstream

**Neither benchmark was run here.** They answer different questions and require
separate records. Use an approved synchronized time reference and report timestamp
uncertainty; record deployment/configuration, inventory, actual polling periods,
sample coverage, dropped/missing samples, and a bounded observation/recurrence
window agreed before execution. Keep raw identifiers and captures private.

| Benchmark | Start and end | What it establishes |
|---|---|---|
| **A: HA event -> diyHue cached-Hue-state reflection** | Start at the authoritative HA event timestamp for the selected change; also record arrival at diyHue to separate delivery from local processing. End when the matching mapped value and availability are committed to the cache actually served by v1 REST, not when a callback merely receives the event. | Upstream reflection latency, including event delivery and reducer/cache work. It does not establish panel display or physical actuation latency. |
| **B: HA change -> native panel display** | Start at the authoritative HA state-change timestamp. End at independently observed matching native panel display; record first matching and settled display separately, including any later regression. Correlate the cache commit and actual panel v1 reads when available. | **Only B is user-perceived display latency.** It includes the firmware-owned polling floor and real transport/rendering effects. A cache-only improvement cannot stand in for it. |

Measure `P` from authorized observations of the actual panel's repeated native v1
reads, across idle and active conditions, and correlate those reads with display
observations. Do not infer `P` from diyHue's poll setting, an HA event interval, or
a stale displayed value. If reads, display timing, or synchronization cannot be
observed, record that benchmark or term as **INCONCLUSIVE**, not a zero delay.

Compare the current measured configuration, a supported/approved shorter poll,
and only then an event candidate, **one change at a time** with matched workloads,
compatibility checks, exact baseline/rollback, and a declared recurrence window.
For the proposed 2 s comparator, HA load and client compatibility must be measured
before accepting it; that number is a hypothesis from the table, not a safe rate
assertion. Report distributions and failures rather than only a mean, and exercise
bursts, event/poll overlap, reconnection, inclusion changes, unavailability,
removal, and credential rotation in a separately approved environment.

Command dispatch, actual physical actuation, reflected/displayed state, and
mesh-confirmed state remain different evidence. **Never infer command latency from
a state polling interval or treat an acknowledgment as proof of actuation.** In
brilliant-mqtt, ordinary MQTT reflection is optimistic
([src/brilliant_mqtt/bridge.py:888](../../src/brilliant_mqtt/bridge.py#L888)); a mesh
RPC can be accepted without actuation
([src/brilliant_mqtt/bridge.py:687](../../src/brilliant_mqtt/bridge.py#L687)), and
mesh confirmation requires a fresh observation in a background policy
([src/brilliant_mqtt/bridge.py:758](../../src/brilliant_mqtt/bridge.py#L758)). Those
facts do not make the proposed Hue cache a physical confirmation source. Any
synchronized gesture-to-actuation/display trial needs separate approval; the
[response runbook](runbooks/wifi-response-qualification.md#phase-4-separately-approved-physical-slider-qualification)
describes that boundary.

## Qualification, abort criteria, and rollback

Before testing, upstream maintainers and the operator must record the permitted
HA load, read/retry/reconnect-storm bounds, client compatibility requirements,
display-benefit criterion, observation duration, and recurrence window. All remain
unmeasured here; without them, benefit/safety qualification is **INCONCLUSIVE**.

| Phase | Required evidence before proceeding | Rollback |
|---|---|---|
| Measure the existing deployment | Both benchmark definitions are executable; current `D`, observed `P`, workload, client behavior, and clock uncertainty are recorded. | Event flag stays off; no event candidate is deployed by this documentation. |
| Test the cheap poll comparator | Isolated shorter-poll result for A and B, HA load, client compatibility, and covered recurrence window. | Event flag remains off; restore the exact previous poll settings. |
| Qualify an additive upstream candidate | Exercise the source-aligned comparator below in shadow/replay before events can write served state; prove reducer ordering, stale-poll fencing, full reconnect baseline, permanent repair polling, availability/deletion behavior, and separate authentication handling before opt-in. | **Flag-off at this phase**, fence/drain stale event work, and retain the existing polling/cache path. |
| Separately approved opt-in | A improves and B meets the predeclared display-benefit criterion without HA load/client regressions, divergence, or reconnect-bound breaches across the declared recurrence window. | **Flag-off at this phase**, fence the event epoch, restore baseline polling settings, and reconcile/verify the served state. |

Abort the event candidate on **event/poll divergence, reconnect-storm bound breach,
HA load regression, or absent display benefit**. A common local generation does
not establish comparable source state: a poll can see a new HA value before its
event arrives. Before events ever write served state, exercise this comparator
in shadow/replay, including that ordering and delayed, missing, or reordered events:

- Compare independent event-derived and authoritative poll-derived candidates,
  preserved before reconciliation can overwrite either, at the **same source
  revision/cut**. The cut must cover inventory and registry changes as well as
  values; local epochs, equal receipt times, or equal values do not prove it.
  Record the source-supported revision or replay barrier that establishes the
  cut. HA may not supply a source revision at all; if the running source cannot
  establish the cut, runtime parity is `INCONCLUSIVE`, never `PASS`.
- Compare the included object set, existence/tombstones, HA-to-Hue mappings,
  capabilities, `reachable`, and applicable v1 state fields `on`, `bri`, `hue`,
  `sat`, `ct`, `xy`, and `colormode`, using the same deterministic translation
  and canonical representation on both sides. Require exact parity, including
  field presence; exclude transport timestamps and local generation counters.
- Declare the transition window **after measuring `D`** and bounding worst-case
  event skew for the qualified conditions; it must be at least
  `max(measured D, worst-case event skew)`, with scheduling/read margin included.
  These bounds remain unmeasured here; without them, qualification is
  `INCONCLUSIVE`. Start the window at the first candidate for a cut.
  Do not reset the deadline on further arrivals. Unequal/unproven cuts during
  that window are pending alignment, not divergence. Compare settled candidates
  once both have consumed the cut; a same-cut mismatch persisting at the deadline
  is divergence and aborts. If a cut cannot be established or completed by the
  deadline, record `INCONCLUSIVE`, keep/return the flag off, and retain polling
  and bounded reconciliation. Never convert missing alignment into `PASS` or
  extend the window silently; a changed budget requires fresh shadow qualification.

Flag-off is available at **every phase**. Because the candidate is additive and
removes no baseline polling path, software reversal is small, but rollback is
complete only when stale writers are fenced and authoritative served state and
client behavior are verified. Preserve failed-run evidence privately.

Issues #149/#150 own queued write policy, #151 owns requested/pending versus
confirmed state, and #152 owns bounded metrics in brilliant-mqtt. This proposal
rewrites none of those streams and defines no metrics surface for them. Before
merging the combined work, validate the documentation and shared semantics against
the sibling branches for all four issues. That check does not replace upstream
implementation qualification or the remaining operator measurements.
