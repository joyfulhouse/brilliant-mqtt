# Mesh write feedback

Mesh lights and switches expose request feedback alongside their existing
confirmed state. This change does **not improve physical response time**.
It makes the conservative confirmation window visible. A bus ACK acknowledges
transport acceptance; it does **not** prove physical actuation.

The shared retained `brilliant/mesh/<peripheral>/state` document always contains
three additional keys for mesh LIGHT/SWITCH primaries:

| Key | Meaning |
| --- | --- |
| `mesh_write_status` | `idle`, `pending`, `unconfirmed`, `contradicted`, `failed`, or `superseded`; none is a success flag. |
| `mesh_requested` | Normalized native target names and string values while pending; `{}` otherwise. |
| `mesh_write_deadline` | Fixed UTC Unix seconds while pending; JSON `null` otherwise. |

During `pending` and `unconfirmed`, an additional `mesh_write_rpc` field
reports whether the bridge received native transport acceptance. Only
`accepted` and `unknown` are published. Raw receipts and errors stay out of
this field. Older agents omit it.

For example, a synthetic dimmer awaiting an OFF observation may publish:

```json
{
  "state": null,
  "brightness": 153,
  "mesh_write_status": "pending",
  "mesh_write_rpc": "accepted",
  "mesh_requested": {"on": "0"},
  "mesh_write_deadline": 2000000080.0
}
```

`mesh_requested` describes a target, not an observed value. It appears only
when the existing pending record is armed after the bus call returns or its
caller deadline expires. There is no requested phase while waiting for the
device write lock. Brightness-only requests contain only the normalized
`intensity` target; they do not invent an `on` target.

During `pending`, primary `state` stays JSON `null` (unknown), while brightness
and auxiliary readings keep their existing observed values. Matching mirror
observations alone do not confirm a write early: the unchanged resolver waits
80 seconds and requires a recent matching observation. Confirmation then
publishes the observed primary value and returns feedback to `idle`.
**Idle means no tracked confirmation, never successful completion.**

A contradicting observation publishes `contradicted` with the observed primary
state. The exception is a write whose native RPC is still running past the
caller deadline (see below): its differing observations are ignored. A bounded
write rejection from the current session publishes `failed` with the last
observation. A reconnect retires the previous session's result even if the
caller has not yet received it. In that case a fresh observation can show
`idle`, not `failed`; neither status proves actuation. With no fresh
matching observation at expiry, a terminal `unconfirmed` document keeps
primary `state` null and retains ordinary auxiliary readings. The next bus
observation resumes normal observed state and idle feedback unless the native
RPC itself is still running.

A newer command synchronously revokes the old record. Existing observation
publishes during the replacement bus call can show `superseded` with an empty
request; otherwise the old retained request can remain during that in-flight
window. On completion, only the newest command can arm pending or publish
failure. No feedback publish or new await precedes the native bus call.

On startup or leadership acquisition the agent publishes `idle`, `{}`, and
`null`, unrelated to any request from a prior process. This does not establish
that a pre-crash request completed. Withdrawal and session teardown revoke
and join feedback publications; an ex-leader sends no terminal clear or shared
mesh offline message. The separate pre-existing confirmation-timer teardown
sweep remains a follow-up.

## Writes that outlive the caller deadline

A write still running at the bus adapter's 5 second caller deadline is
unresolved, not failed. The native RPC keeps running detached, and the
bridge arms normal pending feedback without an acceptance receipt. The admission
ticket that carried the write later reports the RPC's outcome (issue #225):

- **Still running:** the mirror still carries the pre-write value, so a
  differing observation proves nothing and is ignored. A matching
  observation does not count toward confirmation either, because it comes
  before any acceptance. Feedback stays `pending`, and unless a late
  acceptance re-arms the window, it closes `unconfirmed` at expiry. Expiry
  retires the timer, not a still-running RPC. Its primary remains unknown until
  settlement or revocation. The same current RPC can still report failure or
  start a full new hold on acceptance. An inconclusive result after expiry
  allows the next observation to resume normal state without another timer.
  Normally the adapter flags a stuck write for session rebuild after 15 s;
  this rule covers a delayed rebuild, not a longer transport timeout.
- **Late failure:** publishes `failed` with the observed state immediately,
  as an immediate rejection does.
- **Late acceptance:** re-arms a full 80 second window with a new
  `mesh_write_deadline`. The accepted record is installed synchronously at
  native return. Adapter capture provenance fences observations made before
  acceptance, including snapshots delivered later: they cannot contradict
  the request or refresh confirmation. A fresh contradicting observation
  publishes `contradicted` as usual. The monotonic timer runs independently
  of MQTT publication; a slow or stalled re-arm publish cannot extend it.
- **Late timeout or cancellation:** reveals nothing about actuation. The
  original deadline stays, and contradiction handling resumes.
- **Native timeout before the deadline:** the panel library's own "No
  response received!" has already settled. Pending feedback is armed and a
  contradicting observation publishes `contradicted` on the next poll.

A late outcome for a write that was superseded by a newer command, or that
belongs to a withdrawn or reconnected native session, is ignored.

The same acceptance fence applies when native success races the caller
deadline: a settled success retains its actual receipt. Matching observations
must have been captured within 10 seconds of confirmation; delayed delivery
cannot make an old capture fresh. Older captures cannot replace newer evidence,
and a newer contrary observation at expiry prevents confirmation from an older
match. Reconnect observations retire the prior native session's pending record
and resume observed state, so a pre-reconnect match cannot confirm afterward.

## Home Assistant diagnostic

Each mesh primary has one additional MQTT sensor named `<load name> Write
status`, with unique ID `<existing sanitized base>_mesh_write_status`. It is a
diagnostic entity disabled by default. Enable it in the entity settings to
inspect the status, `mesh_requested`, `mesh_write_deadline` and `mesh_write_rpc`.
The RPC attribute is null for older messages, invalid values and statuses
outside `pending` and `unconfirmed`.
It uses the same state topic and expires after 80 seconds without messages.
Existing primary entities and consumers ignoring the new keys retain their
prior behavior.

| Write status | RPC | Operator action |
| --- | --- | --- |
| `pending` | `accepted` | Allow the full 80 s hold. The native mirror has reverted as late as 75.2 s. Check the deadline before treating an unknown primary as a fault. |
| `pending` | `unknown` | Acceptance is uncertain. The RPC may still be running or may have timed out. Avoid blind retries. A late acceptance changes the attribute and starts a fresh 80 s hold. |
| `unconfirmed` | `accepted` | Check observation freshness and session continuity. Confirmation needs a matching capture no older than 10 s at expiry. |
| `unconfirmed` | `unknown` | Check for repeated native timeouts and peer forwarding errors on the leader. Verify the load independently. This result alone cannot diagnose a peer outage. |

On retained replay, an expired pending message also renders `unconfirmed`.
Check publisher health and message freshness before interpreting its RPC
attribute. See [release qualification](release-qualification.md#response-measurements)
for independent response times compared with primary display latency.

On rollback or downgrade, an older agent does not remove this diagnostic's
retained discovery configuration, so an orphaned entity can remain. Remove
it manually using the same convention as a stale peripheral's discovery:
publish an empty retained payload to
`homeassistant/sensor/<existing sanitized base>_mesh_write_status/config`.

The status template uses guarded lookups. Old agents with absent fields,
missing/null/unrecognized status, and malformed pending deadlines render
literal `unknown`. Pending deadlines must be finite non-boolean numbers and
at most 80 seconds in the future. A deadline at or before the consumer's UTC
time renders `unconfirmed`, including retained replay after a crash. Excessive
future skew renders `unknown`. The deadline is computed once when armed;
republishing never renews it. An injectable wall clock supplies only this wire
deadline; confirmation and observation age still use the monotonic clock.
Wall-clock skew can expire feedback early or make it unknown, but cannot
extend the resolver or prove actuation.

MQTT templates evaluate on messages, not continuously. The terminal expiry
publish handles the live case; `expire_after` bounds silence when the publisher
dies. Unavailable, unknown, expired, or idle feedback never implies success.

Template branch tests use stock Jinja2 with explicit HA input stubs:
`value_json` is a decoded mapping, `now()` returns an aware UTC datetime, and
`as_timestamp()` converts that instant to float Unix seconds. Jinja's real
`number`, `boolean`, and `mapping` tests and `tojson` filter are used. Jinja2 is
a development dependency only. **HA-core template validation not performed**;
these tests do not establish compatibility with HA's template environment.
