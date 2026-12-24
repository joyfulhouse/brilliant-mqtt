# Mesh availability publication ownership

Status: proposed; docs-only design for A2 (#301). Refs #225.

## Boundary and decision

Target main's `Bridge`, separate from per-load confirmation and the proposed
[settlement reducer](mesh-write-settlement.md). A2 adds aggregate capacity and
OFFLINE to main's reconcile/prefetched-poll architecture. Keep existing devices,
subscription debt and `_mesh_feedback_tasks` storage.

One synchronous, loop-confined decision point combines leadership, lifecycle/source generation,
capacity proof and cleanup debt. It selects OFFLINE/ONLINE and advances a
monotonic revision on authority/value changes, including OFFLINE-to-OFFLINE
revocation until OFFLINE is accepted. After that, a failed read has no
publication to fence and is not repeated. A resync republishes an accepted
ONLINE to repair the retained copy, without a new revision. Reuse Bridge's generation allocator and aggregate state with only
constant-size current-decision/cache fields. Waiter completion, cached bytes
and partial fitting notifications never establish authority.

Two read tiers apply. A routine complete read begun in a healthy settled scope
blocks **new admissions** until delivery settles; existing admitted members
retain native eligibility, including admitted infrastructure. It keeps ONLINE.
An EMPTY result may finish this harmless fence only with no intervening
revocation, debt, overflow or generation change; it never retires loads.
Initial unknown, missing sequence, failed/cancelled/missing complete aggregate evidence,
coherent explicit outer whole-device deletion, overflow (even with zero tracked
members), new generation and pending cleanup are **real uncertainty**: select
OFFLINE and close every new native start, including infrastructure. Recovery
requires a newer, current-generation, NONEMPTY fitting complete read, settled through
consumer delivery with no cleanup debt or intervening revocation. EMPTY cannot
recover uncertainty. Read failure must revoke at the read boundary even when
the shared caller skips consumers; deletion revokes even with no cleanup slots.
Both fence older suspended batches. Already-issued RPC contracts stay unchanged.

## Owner and waiters

One Bridge-owned publisher task owns ONLINE/OFFLINE attempts, cache commits and
repair. Register it with a distinct mesh-wide identity in existing task storage.
Inventory/push ingress updates the decision and wakes it; reconcile/poll only
request publication. Retain one publisher and the latest desired value, no
transition queue. Reclaim finished tasks without losing publication debt;
the next decision/pass can start a successor.

Waiters use shielding or cancellation-isolating waits. Cancelling a reconcile,
poll, OFFLINE waiter or replacement caller cancels only that wait. No shared
`gather` may transfer cancellation from a waiter to the owner. Replacement
reconcile supplies evidence to the same owner, preserving the sole ONLINE
obligation. Genuine caller cancellation propagates. Shared-loop acquisition,
reconcile and poll are request-only for availability; they never await a stalled owner.
Only lifecycle teardown may cancel it, retaining ownership through actual exit.

The owner serializes broker calls. Before each call it snapshots current
decision/revision/lifecycle and checks live scope; after the await it commits
the cache only if all remain current. Keep main's QoS-0 retained publish:
commit means successful **local publish return**, not broker PUBACK or proof of
retained delivery. Cache records local acceptance;
revocation or an ambiguous/superseded call invalidates it. A changed decision
cannot authorize a concurrent successor publish: first settle the old broker
operation, then publish the latest decision. A stale completion leaves debt
and the owner immediately repairs it without another read or caller. Recovery
native eligibility opens only after current ONLINE local acceptance, settled
current proof and no older availability operation.

Already-handed-off bytes cannot be retracted. Cancellation-resistant calls can
transiently retain obsolete bytes; keep recovery closed until serialized repair.
Failure leaves debt/cache unknown for retry on an existing pass, without busy
retry or extra polling. A call that never exits cannot promise wire convergence.
The election loss callback must synchronously revoke scope/admission,
invalidate cache, start teardown in the
existing task registry, and return without joining it. That teardown owns the
actual-exit join and performs no ex-leader repair. It is a lifecycle task, not
a second publisher. Main currently awaits `withdraw` inside `leader.tick`;
Phase B must change that callback wiring to request teardown. Later shared
passes continue panel work/ticks and refuse mesh acquisition while teardown
is pending. Final session shutdown awaits the full withdrawal barrier with
cancellation isolation; exclude the teardown task from its own join. No
successor mesh task may begin until teardown exits. Route main's existing
`shutdown_mesh_feedback` cleanup through this barrier before closing adapters;
task sweeps must not cancel teardown itself. Cross-client MQTT ordering
against a distinct leader's already-handed-off packets is not guaranteed.

## Outcomes

Final wire assumes serialized delivery and no later event. Cache records local
acceptance; `unknown` cannot suppress repair. Native gate means NEW native
starts; admissions means new mesh members/bindings.

| Event | Final retained MQTT | Local cache | Native gate / admissions |
| --- | --- | --- | --- |
| Ordinary fitting poll, healthy | ONLINE; no OFFLINE attempt | ONLINE | Existing eligible throughout; admissions reopen on settled delivery |
| Hot/shared prefetched fitting poll, healthy | ONLINE; no OFFLINE attempt | ONLINE | Same; shared read fence begins before read await |
| Routine healthy read still in flight | Prior ONLINE | ONLINE | Existing eligible; new admissions blocked |
| Healthy EMPTY, harmless fence only | ONLINE; no retirement | ONLINE | Existing eligible; harmless fence clears |
| Missing sequence, failed/cancelled/missing aggregate, whole-device deletion including zero tracked, overflow, initial unknown, reconnect/new generation | OFFLINE | OFFLINE after local acceptance | Closed, including infrastructure; admissions closed; older batches revoked |
| Pending cleanup, or complete read while already uncertain | OFFLINE | OFFLINE after acceptance | Closed until debt clears and newer NONEMPTY proof settles |
| Newer settled NONEMPTY fitting recovery | ONLINE after old calls settle | ONLINE after current acceptance | Open only after proof and ONLINE commit; admissions reopen |
| EMPTY or partial fitting frame during real uncertainty | OFFLINE | OFFLINE after acceptance | Closed; cannot recover or retire by absence |
| Reconcile replacement or hot poll during recovery | Latest decision: ONLINE only with current recovery proof, otherwise OFFLINE | Current accepted value only | Closed while proof/publication unsettled; owner survives |
| Caller cancellation after publication scheduled | Current decision converges | Current accepted value | Evidence governs; incomplete recovery stays closed |
| Leadership withdrawal request | Last handed-off value; successor owns future value | unknown/unowned | Closed immediately; background teardown joins owner; shared loop continues |
| New leader / same Bridge reacquisition after withdrawal | OFFLINE until its own NONEMPTY fitting proof, then ONLINE | Reset, then its own accepted value | Closed until own proof and ONLINE commit |
| Broker ignores cancellation; obsolete attempt exits | Current decision repaired after obsolete bytes | No stale commit; current only after repair | Closed until current recovery commit |
| Broker error or operation never exits | Earlier/obsolete value possible | unknown | Closed until current acceptance/proof; shared loop continues; final withdrawal barrier waits for exit |

## Required invariant tests

Use real adapter ingress with gated fake MQTT, on source and rebuilt payload.
Assert retained wire, cache, actual native starts and task reclamation together.

| Invariant / finding excluded | Required schedule and assertion |
| --- | --- |
| Serialized current commit (Q-R02) | Pause old OFFLINE, settle newer fitting evidence, release old call (cooperative and cancellation-resistant). Final wire/cache ONLINE; native recovery cannot precede repair. |
| Lifecycle barrier (Q-R03) | Pause OFFLINE, deliver a better claim through a real loss tick, then another tick/panel poll and attempted reacquisition. Shared work returns; teardown stays pending. Release: full withdrawal joins actual exit before successor ONLINE; no old publish/cache afterward. |
| Sole owner survives takeover (R-A2-A01) | Pause recovery ONLINE, run repeated ordinary/hot polls and replacement reconcile, release. Current proof converges ONLINE without an extra reconcile. |
| Waiter cancellation isolation (R-A2-A02) | Pause recovery ONLINE, inject missing sequence, let OFFLINE waiter wait, cancel waiter via poll/caller, release. Cancellation reaches only waiter. Without new proof: OFFLINE/cache OFFLINE/gate closed. Then ordinary fitting poll only: ONLINE/cache ONLINE/native start succeeds without replacement reconcile. |
| Healthy read tier | Repeated healthy ordinary/hot/shared polls and harmless EMPTY produce zero OFFLINE attempts, preserve existing load/infrastructure writes, and block new admissions while reading. |
| Uncertainty tier | Each fault/deletion/cleanup/initial/generation row rejects native starts before/after lock admission. Include failed shared read then EMPTY retry, missing aggregate, zero-tracked overflow/deletion and older suspended batch. EMPTY/partial/older reads cannot recover; newer NONEMPTY proof plus ONLINE local acceptance does. |
| Local acceptance and wire | Gate QoS-0 return separately from fake retained delivery; assert no PUBACK dependency. Delay obsolete packets/returns, then current delivery: cache commits only current revision; final retained ordering matches the serialized owner. |

No permit/history/lease framework, per-member or inventory-inferred removal,
extra polling, transport-completion rewrite, or Q-R01 late-completion
presentation fix. Those settlement/retirement concerns remain PR B / A3.
Phase B starts only after this design is reviewed and merged by the coordinator;
tests for every outcome and invariant precede runtime changes.
