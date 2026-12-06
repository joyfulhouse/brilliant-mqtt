# Mesh availability publication ownership

Status: proposed; docs-only design for A2 (#301). Refs #225.

## Boundary and decision

This targets main's current `Bridge`, not the proposed settlement reducer in
[mesh-write-settlement.md](mesh-write-settlement.md). Main publishes ONLINE in
`reconcile`, shares prefetched reads with `poll_once`, and joins mesh feedback
tasks during withdrawal. A2 adds aggregate capacity evidence and OFFLINE.
Keep its existing devices, subscription debt and `_mesh_feedback_tasks` storage;
availability is mesh-wide, separate from per-load confirmation.

One synchronous, loop-confined decision point combines live leadership,
lifecycle/source generation, aggregate capacity proof and cleanup debt. It
selects OFFLINE or ONLINE and advances a monotonic revision whenever authority
or the selected value changes, including OFFLINE-to-OFFLINE revocation. Reuse
Bridge's generation allocator and aggregate state; at most constant-size
current-decision/cache fields are needed. Never infer authority from a waiter
finishing, cached bytes, or a partial fitting notification.

Two read tiers apply. A routine complete read begun in a healthy settled scope
blocks **new admissions** until delivery settles; existing admitted members
retain native eligibility, including admitted infrastructure. It keeps ONLINE.
An EMPTY result may finish this harmless fence only with no intervening
revocation, debt, overflow or generation change; it never retires loads.
Initial unknown, missing sequence, overflow (even with zero tracked members),
new generation and pending cleanup are **real uncertainty**: select OFFLINE and
close every new native start, including infrastructure. Recovery requires a
newer, current-generation, NONEMPTY fitting complete read, settled through
consumer delivery with no cleanup debt or intervening revocation. EMPTY cannot
recover uncertainty. Already-issued native RPC contracts remain unchanged.

## Owner and waiters

Exactly one Bridge-owned availability publisher task owns both ONLINE and
OFFLINE attempts, cache commits and repair of superseded attempts. Store it in
the existing task registry with a distinct mesh-wide identity. Inventory/push
ingress synchronously updates the decision and wakes that owner. Reconcile and
poll can request publication or wait for a revision; they never publish
availability themselves. Retain at most one task and the latest desired value,
not a queue of transitions. Reclaim a finished task; the next decision/pass
can start its successor without losing outstanding publication debt.

Waiters use shielding or cancellation-isolating waits. Cancelling a reconcile,
poll, OFFLINE waiter or replacement caller cancels only that wait. No shared
`gather` may transfer cancellation from a waiter to the owner. A replacement
reconcile supplies current evidence to the same owner; it cannot cancel the
sole ONLINE attempt without an owned successor obligation. Genuine caller
cancellation still propagates to the caller. Only Bridge lifecycle shutdown
may cancel the publisher, and must retain and join it through actual exit.

The owner serializes broker calls. Before each call it snapshots current
decision/revision/lifecycle and checks live scope; after the await it commits
the cache only if all remain current. Cache means acknowledged current value;
revocation or an ambiguous/superseded call invalidates it. A changed decision
cannot authorize a concurrent successor publish: first settle the old broker
operation, then publish the latest decision. A stale completion leaves debt
and the owner immediately repairs it without another read or caller. Recovery
native eligibility opens only after current ONLINE acceptance, current settled
proof and no older availability operation that could overwrite it.

MQTT cannot retract bytes already handed off. A broker call ignoring
cancellation can transiently retain obsolete bytes; a post-await check protects
the cache, not the wire. Keep the recovery gate closed and serialize a current
repair after that call exits. A failed call keeps debt/cache unknown and retries
on an existing pass, without a busy retry loop or extra polling. A call that
never exits cannot promise wire convergence; poll/shared-loop work returns
without joining it, while withdrawal remains incomplete. Withdrawal first
revokes scope and native admission synchronously, invalidates cache, then joins
the owner; it publishes no ex-leader repair. Same-process reacquisition waits
for this barrier. A distinct leader cannot retract a prior publisher's
already-handed-off packet; cross-client MQTT ordering is not guaranteed here.

## Outcomes

Final values assume required broker calls settle successfully and no later
event. `unknown` cache never suppresses repair. Native gate describes NEW native
starts, not already-issued RPCs; admissions means new mesh members/bindings.

| Event | Final retained MQTT | Local cache | Native gate / admissions |
| --- | --- | --- | --- |
| Ordinary fitting poll, healthy | ONLINE; no OFFLINE attempt | ONLINE | Existing eligible throughout; admissions reopen on settled delivery |
| Hot/shared prefetched fitting poll, healthy | ONLINE; no OFFLINE attempt | ONLINE | Same; shared read fence begins before read await |
| Routine healthy read still in flight | Prior ONLINE | ONLINE | Existing eligible; new admissions blocked |
| Healthy EMPTY, harmless fence only | ONLINE; no retirement | ONLINE | Existing eligible; harmless fence clears |
| Missing sequence, overflow including zero tracked, initial unknown, reconnect/new generation | OFFLINE | OFFLINE after acceptance | Closed, including infrastructure; admissions closed |
| Pending cleanup, or complete read while already uncertain | OFFLINE | OFFLINE after acceptance | Closed until debt clears and newer NONEMPTY proof settles |
| Newer settled NONEMPTY fitting recovery | ONLINE after old calls settle | ONLINE after current acceptance | Open only after proof and ONLINE commit; admissions reopen |
| EMPTY or partial fitting frame during real uncertainty | OFFLINE | OFFLINE after acceptance | Closed; cannot recover or retire by absence |
| Reconcile replacement or hot poll during recovery | Latest decision: ONLINE only with current recovery proof, otherwise OFFLINE | Current accepted value only | Closed while proof/publication unsettled; owner survives |
| Caller cancellation after publication scheduled | Current decision still converges | Current accepted value only | Follows evidence, never waiter completion; incomplete recovery stays closed |
| Leadership withdrawal | Last handed-off value; successor owns future value | unknown/unowned | Closed; no ex-leader repair; withdrawal joins owner |
| New leader / same Bridge reacquisition after withdrawal | OFFLINE until its own NONEMPTY fitting proof, then ONLINE | Reset, then its own accepted value | Closed until own proof and ONLINE commit |
| Broker ignores cancellation; obsolete attempt exits | Current decision repaired after obsolete bytes | No stale commit; current only after repair | Closed until current recovery commit |
| Broker error or operation never exits | Wire may retain earlier/obsolete value | unknown | Closed until current acceptance and valid proof; no shared-loop join; withdrawal cannot complete while operation lives |

## Required invariant tests

Use real adapter ingress with gated fake MQTT, on source and rebuilt payload.
Assert retained wire, cache, actual native starts and task reclamation together.

| Invariant / finding excluded | Required schedule and assertion |
| --- | --- |
| Serialized current commit (Q-R02) | Pause old OFFLINE, settle newer fitting evidence, release old call (cooperative and cancellation-resistant). Final wire/cache ONLINE; native recovery cannot precede repair. |
| Lifecycle barrier (Q-R03) | Pause reconcile's OFFLINE, withdraw, attempt reacquisition, release. Withdrawal cannot finish with a live old publisher; after successor ONLINE no old operation can publish/cache. |
| Sole owner survives takeover (R-A2-A01) | Pause recovery ONLINE, run repeated ordinary/hot polls and replacement reconcile, release. Current proof converges ONLINE without an extra reconcile. |
| Waiter cancellation isolation (R-A2-A02) | Pause recovery ONLINE, inject missing sequence, let OFFLINE waiter wait, cancel waiter via poll/caller, release. No transitive owner cancellation; latest proof determines final wire/cache/gate. |
| Healthy read tier | Repeated healthy ordinary/hot/shared polls and harmless EMPTY produce zero OFFLINE attempts, preserve existing load/infrastructure writes, and block new admissions while reading. |
| Uncertainty tier | Each fault/cleanup/initial/generation row, including zero tracked overflow, rejects native starts before and after lock admission; EMPTY/partial/older reads cannot recover. New NONEMPTY proof plus ONLINE acceptance recovers. |

No permit/history/lease framework, per-member or inventory-inferred removal,
extra polling, transport-completion rewrite, or Q-R01 late-completion
presentation fix. Those settlement/retirement concerns remain PR B / A3.
Phase B starts only after this design is reviewed and merged by the coordinator;
tests for every outcome and invariant precede runtime changes.
