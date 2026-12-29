# Canary rollback: operator procedure

This procedure applies to the retained canary baseline created by fleet
provisioning or a manual agent update/redeploy. Use Home Assistant's existing
Brilliant MQTT integration. No shell commands, panel credentials, or direct MQTT
publishes are needed for these operations.

## Before the canary

1. Record the panel's HA entity/device and the reviewed candidate identity. A
   version string alone does not distinguish builds. Resolve an identity refusal
   by selecting a reviewed newer ordinal or explicitly reviewing the exact
   single-operation `release_override` shown by `redeploy`. Never put an override
   into an automation or repair configuration.
   Onboarding/migration uses the same admission policy before capture or staging.
   If refused, review the displayed binding and explicitly paste it into the
   optional release-override field to authorize that one transaction. An identical
   payload ends with no staging or layout change. A migration with a mixture of
   unchanged and differing components is refused so unchanged selectors survive;
   use the targeted component management path instead.
2. Run the targeted update. Before any candidate CA, config, or code mutation, the integration
   captures a complete baseline and durably records `armed`. Capture fails closed
   if code is missing, deployment correlation is unsupported, the prior bridge
   cannot run, storage is insufficient, or a bound is exceeded. An existing
   retained baseline normally blocks another update. See the exception below
   before selecting Upgrade All.
3. In Settings > Devices & services > Brilliant MQTT, download diagnostics. In
   `provisioning.retained`, record the exact `name` (transaction UUID), `panel`, and
   `state`. Give these three values and the targeted entity to the second operator.
   Do not distribute the integration's private storage files or on-panel archive.
4. A completed update retains `soak` even though the execution journal is cleared.
   Leave it retained for the full canary observation period. There is no automatic
   expiry or background reaper. Legacy HA mirror retirement and Hue CA changes are
   deferred while the core baseline is retained. Repair (automatic, button, or
   `brilliant_mqtt.repair`), post-OTA refresh and component enablement never change
   the panel's bridge or watchdog code while any baseline for it is retained, in
   any state including `restored`. They still restore the installed release's
   units, configuration and services, and refuse with
   `baseline_retained_finalize_first` when code would be needed.

## When a new version replaces a healthy soak

**Installing a newer version through the update entity, including Upgrade All,
can end the current soak.** Exclude a panel from the upgrade if you want to
keep its previous rollback point. Waiting, restarting HA, repairs, unversioned
redeploys, release overrides and restart pilots never request this rollover.

HA requires a single matching owner and address, the pinned host key, no active
recovery, a healthy named `soak` and a different bridge digest with both a
higher release ordinal and a higher three-part version. It checks broker
connectivity, online status and matching version and deployment metadata
received within the panel's resync interval plus one minute. The interval is five
minutes unless `resync_seconds` is set for the panel in Home Assistant; a different
value that is only on the panel doesn't count. The check accepts at most
an hour and a minute, so a panel with a longer interval can only be updated within
an hour of its last report, for example after its bridge restarted. After an HA restart, retained messages alone cannot
authorize retirement. The live bridge must also match the installed code,
private release records, service process and deployment. Its bus phase marker
must report a successful read within 30 seconds for that boot and process.
Missing or stale evidence blocks rollover. If HA reports `baseline_offline`,
check the panel connection and MQTT broker. For `baseline_health_unconfirmed`,
check panel health and wait for fresh version and deployment reports that
match the retained installation. Neither condition calls for deleting a
backup. If the reports still disagree after a resync, review diagnostics
before retrying.

HA first verifies the existing archive and its release pin, if present. It
captures and verifies the running installation while retaining that archive.
Both must fit on the panel at once. If space runs out or a release already
has a conflicting pin, the old rollback point stays in place.

Only this operation can admit the exact pair of verified archives. HA saves
the replacement as `armed` and the old record as `finalizing` in one retained
journal write before removing the old archive. Transfer waits for a fresh
check of the running process and the single remaining backup.
A health or owner refusal after that write reports
`provisioning_recovery_required` with a Repair, not `baseline_offline`.

After an interruption, check diagnostics before retrying. Resume a pending
named finalization as described under Rollback inventory. If only the
replacement remains armed without an active update, verify its name, owner,
address and pin. Use the named rollback action for that replacement to
restore the incumbent. This restarts the bridge. That action connects to
the recorded address. If the panel moved, use the changed-address rollback
described under "Changing a panel's network address with a retained baseline".
It accepts this `armed` replacement with the same identity checks. Verify
health before explicitly finalizing the restored record. If an extra capture has no HA
record, preserve both the HA records and the panel files for recovery review.
Never delete an archive to make space.

## Incumbent restart pilot (off by default)

For a supervised trial on the designated i.MX6, use a running bridge with a
single existing 32-character lowercase hexadecimal deployment ID and
deployment-aware metadata. Avoid concurrent panel or broker edits.

**This action installs an update. It is not a dry run.** As an HA admin,
call `brilliant_mqtt.rehearse_update` directly with response data requested.
Select the panel's own Brilliant update entity and independently verify the
pinned SSH host key's full SHA256 fingerprint. Do not supply a private key,
password, HA device/area target or release override.

```yaml
action: brilliant_mqtt.rehearse_update
data:
  update_entity: update.brilliant_office_bridge
  fingerprint: "SHA256:<replace with the verified fingerprint>"
  confirm_update: true
```

Only this managed update can use the selection. It does not enable automatic
repair, re-pin a changed key, or arm a future update. Cancellation, failure or
entry reload invalidates the selection. So does disabling or removing the
update entity, or moving it to another entry or panel. Renaming it, or
changing its icon or area, does not. A fresh call requires fresh consent.
The existing bounded connection and archive retries never repeat the rehearsal.
Missing incumbent, mismatched identity or failed rehearsal stops the update.

`update: complete` and `rehearsal: passed` mean both checks succeeded.
`update: unchanged`, `rehearsal: not_run` and `rehearsal_ms: 0` mean release
admission found no update, so no restart was tested. Errors report the
rehearsal outcome separately; a passed rehearsal does not prove deployment.
`rehearsal_ms` measures elapsed time from starting the check through observer
cleanup, including any bounded recovery attempt. It excludes the initial
snapshot, capture and deployment, and is not a measurement of service downtime.
The last call's outcome and timing are also in the panel's runtime `update`
diagnostics until another update or reload.

The alternative HA process environment variable
`BRILLIANT_INCUMBENT_PILOT_FINGERPRINT` still selects one verified fingerprint
for eligible upgrades and managed updates while set. First installs with no
prior bridge skip that environment check. Leave it unset in normal use and
remove it after the trial. The one-call action does not edit the environment.

On an admitted upgrade or managed update the pilot subscribes, checks the live
environment, changes only the deployment ID and requests one extra bridge
restart. It allows up to 90 seconds for fresh matching MQTT evidence. Service
and subscription acknowledgements have separate 20-second limits. Release
identity checks can take up to 60 seconds each. The post-health snapshot gets
one 90-second budget for its 40-second service sampler and five file probes,
not 20 seconds for all six commands. Rehearsal time still counts against the
update retry budget, so a long check can leave no time for an upload retry.
A successful trial captures the baseline **after** this check, including the new ID. The
admission audit can already exist. Leave any existing retained baseline intact.

If the check fails, candidate staging stops. The new ID may remain on disk.
A missing acknowledgement can mean the restart ran. HA attempts a bounded
service start after a failed or unacknowledged restart, or if the restart was
acknowledged but fresh health failed or was cancelled. The start uses the same
fenced session, never a second restart. Acknowledgement of a start is not
proof of health and does not let the update proceed. Check the incumbent
service, MQTT health and live configuration before retrying, especially after
a disconnect or cancellation. Never copy an old environment over a newer edit.
A timed-out remote operation may still be in flight.

For an explicit update, the runtime diagnostics and HA action error use
`rehearsal_<stage>_timeout` or `rehearsal_<stage>_failed`. A `health` error
concerns fresh MQTT proof; `health_mismatch` means the observed identity did
not match. A `snapshot`, `correlation` or `close` error occurs after health
was observed, before baseline capture. `rehearsal_snapshot_changed` means
that a completed resample did not match the expected state. Do not infer an
unhealthy bridge or repeat a restart from those codes. Actionable panel
evidence keeps its own code instead: `service_crash_looping` means the
restarted bridge or a watchdog kept restarting after fresh health, and
`release_identity_changed` means installed release bytes changed. A rotated deployment
ID can invalidate a previous override; verify current identity afresh.

Before considering wider use, record the pilot build and layout, restart
count, service downtime, time to fresh metadata/state/discovery, total elapsed
time versus an ordinary operation, CPU and memory peaks and UI responsiveness.
Check disconnect and cancellation recovery separately. No live measurements
have been recorded here. Off-device tests do not qualify this for default use.

## Roll back now

1. Confirm the affected panel and baseline UUID from diagnostics. Keep its current
   HA configuration and host-key pin available; recovery resolves the root
   credential from that configuration. Do not delete/recreate the integration,
   change broker credentials, or run a concurrent update during recovery.
2. In Developer tools > Actions, select **Brilliant MQTT: Roll back retained
   canary**, target exactly one entity on that panel, and supply the recorded name:

   ```yaml
   action: brilliant_mqtt.canary_rollback
   target:
     entity_id: binary_sensor.brilliant_office_bridge_health
   data:
     name: "12345678-1234-4abc-8def-1234567890ab"
   ```

   Replace both example values with the handoff values. Untargeted and multi-panel
   calls are refused. The integration verifies the named record's panel ownership.
3. Allow up to **300 seconds overall**, including a maximum **90-second MQTT
   verification window**. A stale retained `online` message is insufficient. The
   integration verifies exact restored code, CA, configuration bytes/modes, units,
   service state, and layout, then restarts with a newly generated recovery
   deployment ID. Only fresh availability, matching metadata, state, and discovery
   from that attempt authorize success.
4. Download diagnostics again. Success is `state: restored` with a new
   `recovery_deployment_id`. The execution journal is cleared only after this
   evidence is durably saved. Confirm normal panel behavior during the agreed soak;
   MQTT verification does not prove physical slider latency or electrical behavior.
5. If HA restarts or the action is interrupted, allow the existing recovery runner
   to reconcile durable intent. A restore operation is explicitly journaled as
   rollback; it is never recovered as an unactivated candidate cleanup. Retrying a
   failed rollback uses another fresh deployment ID. For a panel whose address
   changed after capture, use the manual repair described below; that action is
   not replayed at its new address after a restart.

Restoration is byte-exact **except for the deployment-correlation field in the
live environment file**. That field must change to reject delayed messages from
the prior deployment. The captured deployment ID remains provenance in the
baseline; it is never reused as recovery evidence. A first-install undo restores
verified absence and does not claim a predecessor MQTT session.

## If recovery fails

Keep the baseline, journal, and HA panel configuration. Do not delete private
files to silence a repair issue, and do not finalize a failed recovery. Repairs
surface stable failure codes; remote stderr and raw stored dictionaries are not
operator output. Diagnostics identify the active journal's `name`, `panel`,
`operation`, `phase`, and allowlisted `last_error` when present, independently of
whether that panel has an HA owner. `last_error: null` means no error was saved;
it does not mean recovery succeeded. Releases after 0.11.3 save every recovery
failure before durable restore intent with stage `recovery` and one of the codes
below, so a stuck journal carries a reason after its next attempt. `unknown`
means a token was deliberately withheld. Older failures cannot be reconstructed
from phase alone. Preserve the journal and baseline
while obtaining redacted diagnostics and the HA repair/log code.

| Code/state | Operator action |
| --- | --- |
| `baseline_capture_failed`, `baseline_verify_failed` | Candidate mutation is refused. Preserve the incumbent; investigate missing/drifting code, permissions, free space, or capture bounds before retrying. |
| `baseline_retirement_blocked` | Could not prove an exclusive, matching rollback before retirement. The new retirement was not authorized. See Rollback inventory below. |
| `baseline_admission_occupied` | An existing capture-shaped directory blocked this update **before capture**. Its owner, completeness and age are not established. |
| `baseline_inventory_ambiguous`, `baseline_read_failed` | Unexpected rollback artifacts, conflicting pins or inconclusive inventory. Stop and preserve the evidence. |
| `baseline_capture_interrupted` | Cleanup of this attempt's unused capture was not confirmed. Preserve artifacts and follow Interrupted baseline capture. |
| `transaction_in_progress` | Another operation holds the shared panel lock. Allow it to finish and retry. |
| `provisioning_recovery_required` | An interrupted provisioning journal on this or another panel must be recovered first. Diagnostics name it (`provisioning.name`, `panel`, `phase`, `last_error`). Resolve that journal's own code below; for an onboarding that never created an HA panel, see [Interrupted onboarding without an HA panel owner](#interrupted-onboarding-without-an-ha-panel-owner). Operations stay serialized; nothing is skipped. |
| `recovery_connection_failed` | Recovery could not reach the panel at the journal's recorded address. Bring the panel online. If its address or root password changed and it has no HA panel entry, settle it with Add Brilliant panel (below); otherwise repair the owning panel's address/credentials. |
| `panel_authentication_failed` (stage `recovery`) | The recorded root password was rejected. Same remedy as above, with the current password. |
| `panel_identity_mismatch` (stage `recovery`) | The host no longer proves the journal's pinned SSH identity. Do not trust a new key automatically; confirm the physical panel and address before any further action. |
| `recovery_artifact_invalid` | The journal's recorded candidate or snapshot cannot be reconstructed. Preserve everything and send redacted diagnostics to the maintainer. |
| `baseline_retained_finalize_first` | A rollback baseline remains for this panel. Keep it through the agreed soak. After sign-off, explicitly run Finalize retained canary with its transaction name before another update, or roll back; rejection leaves the baseline intact. Repair, post-OTA refresh and component enablement report the same code instead of installing or replacing bridge or watchdog code while the baseline is retained. |
| `release_update_required` | Repair, post-OTA refresh and component enablement keep installed code and only install code that is missing. Change it with the canaried Update entity or `brilliant_mqtt.redeploy`. |
| `rollback_credentials_unavailable` | Restore the exact HA panel owner/configuration and its pinned host identity; then retry. Do not enable automatic host-key trust. |
| `canary_owner_changed` | The original panel owner, address, pin, slug or login changed, or more than one owner matches. Preserve the baseline and verify the panel configuration before another explicit action. |
| `canary_record_changed` | The exact retained record or active operation changed. Preserve the journal and baseline; let another active operation finish before retrying. |
| `canary_action_unavailable` | This manual address path cannot settle the retained state or provenance. Preserve interrupted or inconsistent work for maintainer investigation. |
| `canary_manual_action_required` | An interrupted rollback holds the fleet provisioning slot. Check panel and broker connectivity, then explicitly choose Rollback again for the same panel and baseline at the changed address. See the retry procedure below. |
| `rollback_health_failed` | Bytes may already be restored. Check HA's broker connection and panel connectivity. Retained MQTT history cannot satisfy this check. Retry after resolving connectivity. |
| `rollback_deadline_exceeded` | Treat recovery as unverified. The pending journal remains; remote restore processes are terminated and settled before reuse. Resolve connectivity/storage delays before retrying. |
| `rollback_failed` / `rollback_failed` state | Preserve artifacts and the actionable repair code for the maintainer. A missing or changed pinned release is not silently replaced with bundled code. |

## Finalize only after sign-off

Finalization intentionally and permanently removes this recovery guarantee.
After the second operator confirms the canary result (or completed rollback),
invoke **Brilliant MQTT: Finalize retained canary**, with the same single target
and name:

```yaml
action: brilliant_mqtt.canary_finalize
target:
  entity_id: binary_sensor.brilliant_office_bridge_health
data:
  name: "12345678-1234-4abc-8def-1234567890ab"
```

For a new retirement, HA checks the inventory before saving `finalizing`
and deleting artifacts, all on the same pinned connection. If HA
restarts, the existing recovery runner finishes ordinary unchanged-address
deletion at that address.
Changed-address actions require fresh manual admission as described below.
Download diagnostics and confirm the name no longer appears. Successful
finalization synchronously purges the named HA retained record and the on-panel
archive and `complete.json`; no deferred garbage collection is required.
Finalize promptly at the agreed soak end to bound the extra credential
storage window. Until explicitly finalized, the baseline has no automatic expiry.
An in-flight execution journal prevents finalization. Uninstall
also refuses to destroy a retained baseline; finalize intentionally first.

## Changing a panel's network address with a retained baseline

Before a planned move, check every retained row for pending work and resolve
it at the current address. Keep the panel subentry and its SSH identity.
If the address has already changed, follow the manual procedure below.

Changing a panel subentry's network address leaves the retained baseline's
original address intact. Home Assistant raises **Finalize or roll back [panel name]
at its new address** when it detects this difference. Open that repair and
explicitly choose finalize after sign-off, or rollback. The existing
`canary_finalize` and `canary_rollback` actions also support this path when you
target exactly that panel and supply its baseline name.

Each action freshly verifies the current address against the baseline's pinned
SSH identity and authenticates using the panel subentry's current login. This
permission applies to that action only. The integration does not move the
baseline, change its recorded address, or automatically repeat the action on
startup or reload.

Rollback also accepts one `armed` shape: an agent update baseline left
without an execution journal, for example after an interrupted newer update
during a healthy soak. Its recorded phase must still be `staged`, with a
complete capture, no recovery deployment ID and no finalization origin. The
panel at the new address must present the same retained SSH identity and pin.
An `armed` installation or upgrade baseline, or one with an active journal,
recovery evidence or a finalization origin, is refused before any login.
Finalize never accepts an `armed` baseline at a changed address. Roll back
first, verify health, then explicitly finalize the restored record.

If Finalize failed at the old address and the baseline is already `finalizing`,
correct the panel address and explicitly choose **Finalize** again. Rollback is
disabled once this intent is recorded. Changed-address finalization saves a
`manual_address` origin on the exact retained record before dispatch. This is
not permission for automatic cleanup. If the reply is lost before or after
deletion, check the panel identity and explicitly **Finalize** that same
transaction again. This requires a fresh login and identity check even if the
address reverts. An already deleted capture is accepted only on resumption of
recorded finalization, never as proof for a new retirement.

An interrupted changed-address rollback keeps `canary_manual_action_required` in
the shared journal. Healthy panels can run, but fleet updates must wait. After
checking the panel, login and broker connection, reopen the repair and select
**Rollback** for the same baseline, or run the same targeted rollback action.
Each selection authorizes one attempt with a five-minute recovery deadline.
Startup and reload never retry it. Keep the journal and baseline intact.

The action checks the current owner, SSH identity, retained capture and matching
manual transaction again. Before verification it retries the restore with fresh
health evidence for an installed predecessor. After verification it only finishes
outstanding candidate cleanup and journal retirement. A failed retry preserves
the pending work. If the address reverted, the owner is missing, or the records
disagree, preserve the evidence and seek maintainer assistance.

Before recording a new rollback intent, the action verifies the retained capture
at the current address. If an interrupted finalize already removed that capture,
rollback refuses without creating a new execution journal or restoring files.

After rollback completes, this path refuses finalization of restored baselines
from an original install or upgrade. The stored evidence cannot distinguish an
owned restore from completed onboarding compensation that had no configured
owner. Keep that baseline and its repair for maintainer assistance with manual
finalization. Restored update baselines remain eligible when their fresh restore
evidence and current owner are consistent.

If the configured address changes back while the repair form is open, the stale
form refuses. Only use an ordinary targeted action if no manual rollback is pending.

If the panel owner, slug, pin, or exact retained record changes during the action,
or ownership is ambiguous, the action refuses with a typed code and leaves the
repair available. Another active operation must finish first. Preserve unresolved
or inconsistent recovery state for investigation; the repair does not discard
that evidence to make progress. Other healthy panels can continue to start.

Automatic retargeting of retained baselines and provisioning journals is outside
this manual path. Live panel validation remains required.

## Storage, limits, and evidence

- Release-link predecessors are verified and pinned in their existing immutable
  release directory with a retention marker. Cleanup refuses to delete a pinned
  release. Independently selected fixed trees and mutable config are archived.
- Legacy predecessors use one persistent `/var/brilliant-mqtt/.rollback/<id>/`
  archive. Completion is atomically published and fsynced before mutation. Initial
  tunable capture bounds are 32 MiB expanded, 4096 entries, 120 seconds, and a
  32 MiB free-space reserve. Partial captures never authorize mutation.
- HA stores passive retained metadata separately from the execution journal using
  its existing private atomic Store. The retained record omits `root_password`.
  The temporary execution journal still needs that credential for crash recovery.
  Interrupted onboarding compensation resumes from that matching active journal,
  even before the HA panel owner has been created. Its distinct onboarding rollback
  operation preserves this authority across a restart. Post-soak named rollback
  still requires the current matching HA owner; retained storage gains no root password.
  Byte-exact environment recovery also duplicates the **live MQTT broker credential**
  in the retained HA `.storage` record and the on-panel archive during soak. The
  on-panel `complete.json` is private capture metadata (hashes, paths and identity),
  not raw environment bytes; it is purged alongside the archive. Thus the widened
  at-rest footprint includes `root_password` in the temporary execution journal
  and the live MQTT broker credential in both that journal and the retained baseline.
  Secret-bearing files and `complete.json` have mode `0600`; on-panel capture
  directories have mode `0700`. These copies are necessary for crash-safe recovery.
  Private permissions and redacting representations are not encryption: theft of
  HA storage or the panel archive requires rotation of exposed broker credentials
  (and the root password if the execution journal/configuration was stolen), then
  revalidation of the panel owner, host pin, and broker connection.
- The operator service targeting, complete restore, interrupted restore/finalize,
  stale MQTT rejection, and reconnect failure are exercised in
  `ha/tests/test_canary_rollback.py`. `ha/tests/test_canary_broker.py` executes the
  production filesystem/process recipes with a disposable loopback `amqtt` broker
  and a real MQTT disconnect/reconnect. The publisher and systemd state are test
  fixtures; this is not a hardware, production-broker, or physical-actuation claim.

Maintainer rehearsal (from the repository root):

```sh
umask 0022
PYTHONDONTWRITEBYTECODE=1 uv run --project ha pytest -s -c ha/pyproject.toml \
  ha/tests/test_canary_rollback.py ha/tests/test_canary_broker.py
```

The broker test uses `uv` to run pinned `amqtt==0.11.3` in a disposable Python 3.10
environment, listens only on loopback at an OS-assigned port, and shuts down the
process after the test. Sanitized measured recovery/reconnect durations are printed
by the test. Those measurements are rehearsal evidence, not a production SLA.

## Restored baseline without an HA panel owner

An interrupted Add Brilliant panel operation can successfully restore its prior
state before any panel subentry was created. Its verified `restored` baseline
still protects that result. To intentionally remove that guarantee, start **Add
Brilliant panel** and enter the panel's current address and root password.
Home Assistant matches the retained address or SSH identity and compares both
stored identity fields before offering the fresh password. A moved address works
when it presents the same retained identity. A conflicting identity is refused.

After authentication, an explicit confirmation names the transaction, host and
fingerprint and explains the permanent loss. Cleanup proceeds only while no
configuration entry owns the pin or transaction and no execution journal exists.
It accepts verified restored onboarding baselines, including a verified
first-install undo to absence. It also accepts one narrower case: an `armed`
onboarding baseline whose phase is still `staged`, whose recovery deployment
id is empty, and which has no execution journal and no panel subentry. That
can happen if a journal save failed before staging or recovery already cleaned
up an inactive staged candidate.
Confirming it re-reads the panel, requires the live owned files to match the
capture, requires `check_restored` to succeed, and requires this transaction's
release directory to be absent. Only then does it delete the capture and the
Home Assistant baseline. It still refuses armed baselines that have left
`staged`, soaking, failed, or unverified recovery states. Successful cleanup
continues normal panel setup; it does not automatically install a release.

Fresh login credentials remain in the active flow only and are never written to
retained metadata. If cleanup is interrupted after durable intent, its
`ownerless_restored` finalization marker preserves that provenance. Background
recovery does not reuse stored credentials to finish this operation. Start Add
Brilliant panel again, authenticate freshly and confirm again. Unmarked older
`finalizing` records are not accepted through this path because their original
state cannot be proven; preserve those records for investigation.

## Adding a removed panel again during its soak

Deleting a panel in Home Assistant leaves its agent running and its `soak`
baseline in place. A new installation is refused while that baseline exists, and
the canary actions need the panel's entry. **Add Brilliant panel** therefore offers
to add the installed panel again. It asks for a name and an explicit confirmation,
and creates only the missing entry. It writes nothing to the panel, keeps the MQTT
slug and the installed mesh priority (also `0`, but not one that another panel uses),
and leaves the baseline and its record unchanged. If the removed panel was the fleet's
default scene panel, or the fleet has none, the panel gets that role.

Home Assistant doesn't know what else you had set up. Feature overrides and your own
`hot_poll_seconds` or `resync_seconds` are not restored. A voice satellite, Hue CA
recovery and a watchdog that was added after the baseline keep running on the panel but
are shown as off. Set again what you use.

Home Assistant offers this only if exactly one retained record matches the pinned
SSH identity, its state is `soak`, no provisioning journal is active, no entry owns
the panel, and the broker is the same. Right before it creates the entry it checks
that again, and that the panel's environment file names the same deployment and
slug. Otherwise it refuses with `ownerless_recovery_unavailable`; keep the baseline
and report the case, because there is no other supported way out yet. Afterwards,
finalize or roll back the baseline with the panel's canary actions as usual.

## Rollback inventory

Before a fresh named retirement at either address, HA requires a single
private capture matching the retained **capture identifier** and manifest
digest, component identities, archive digest and applicable release pin. The
capture identifier is not the HA transaction name. HA refuses extra entries,
including hidden partial captures, ambiguous ownership, a missing capture or a
failed probe. A preflight refusal leaves the original `soak` or `restored`
record intact. It does not request a rollback or record deletion intent.
The named rollback action remains available with its own verification gates.
If `finalizing` was **already** recorded, resume that same retirement rather
than starting a new one: removal may already have succeeded. A moved address
still requires a fresh manual grant. Never use an update to settle recovery.

1. Stop work on this panel. Check the pinned host, active journal, retained
   rows and HA update stage. Preserve a private backup before investigation.
2. Inspect `/var/brilliant-mqtt/.rollback` without following links, including
   dot entries, and check for release `.rollback-retained` pins. Compare each
   identifier and the SHA-256 of `complete.json` with independently retained
   metadata. Never post directory listings, manifests, archives or HA storage.
3. A missing archive is **not** evidence of successful retirement. For a
   missing or mismatched capture, verify the panel address, storage mount and
   original HA backup with the maintainer. If they cannot establish ownership,
   keep the record and hold the panel. Do not fabricate a replacement record.
4. For `.tmp`, `.finalizing`, extra pins or older captures, recover only a
   matching durable operation via its supported flow. No automated deletion
   is authorized. Without a matching recovery path, preserve all files and
   request maintainer review. Do not rename, purge, reinstall, or retry to
   force cleanup. A transient read failure can be rechecked after connectivity
   is restored and the same record and panel identity have been confirmed.

## Interrupted baseline capture

`baseline_capture_interrupted` can mean the post-capture snapshot failed or
changed and the bounded attempt to remove that unused baseline also failed.
In 0.17.2 the same code was also used at admission, with the durable update
checkpoint still at `connect`. New requests now record `admission` before the
inventory probe and use separate codes for a pre-existing hold. This probe
precedes release enrollment, incumbent rehearsal and capture. A `baseline`
checkpoint alone does not prove that capture completed. For example,
`baseline_capture_failed` can follow a lost reply **after** publication.
Do not assume that error means there is nothing on the panel.
No candidate mutation was authorized. The baseline may exist without an HA
retained record, so the named `canary_finalize` action cannot necessarily settle
it. Uninstall can refuse with `baseline_retained_finalize_first`.
If the operation is cancelled and cleanup also fails, cancellation propagates
and a sanitized `baseline_capture_interrupted` warning reports the possible
stranded baseline. Preserve any existing journal and baseline in this case too.

Restore connectivity, preserve the installation, and collect redacted HA
diagnostics and read-only service status for maintainer assistance. Settle any
existing recovery journal through its supported HA recovery flow. Do not delete
baseline directories, release pins, or HA storage, and do not uninstall while
recovery remains unresolved. A retry is not guaranteed to remove an orphaned
capture; automated orphan cleanup is outside this change.

Integration 0.12.3 and older could leave such a capture behind when an update
was interrupted just after its backup was written, and still allow a later
update. Newer versions refuse the next update instead, with
`baseline_admission_occupied` (only the leftover exists) or
`baseline_inventory_ambiguous` / `baseline_retirement_blocked` (it exists next
to the current rollback point). The panel keeps running its installed agent.
No supported action removes the leftover yet: `reconcile_capture` accepts only
the later history it was written for. Open an issue with redacted diagnostics.

## Interrupted onboarding without an HA panel owner

If Add Brilliant panel is interrupted before activation with a `staged` journal,
use the same recovery steps below. The first confirmation cleans up only the
inactive candidate and clears its journal. **Remove unactivated onboarding
baseline** then asks separately for permission to verify and discard that
transaction's capture. If verification fails, the baseline stays armed.
Resolve the reported error and retry **Add Brilliant panel**.

A `snapshot_probe_failed` refusal names the read-only probe branch that refused.
The probe samples `brilliant-mqtt`, `brilliant-wifi-watchdog` and
`brilliant-bus-watchdog` with `systemctl is-enabled` and batched `systemctl show`
calls, then reads the agent's environment, version and unit files:

| Detail | Meaning |
|---|---|
| `exit 41` | `/var/brilliant-mqtt/current` exists but is not a symlink. |
| `exit 45` | An unexpected `is-enabled` value, a `systemctl show` call that exited non-zero or printed a malformed reading, or the probe passed its 40 s deadline. A timing failure (see `exit 46`) also reports 45 once any unit read something other than `active/running` or `inactive/dead`, an unknown restart counter, or a reading different from its first one (for example a restart count going from 0 to 1, or `inactive/dead` changing to `active/running`). |
| `exit 46` | A timing failure with every reading steady: one `systemctl` call took longer than 3 s, or more than 4 s passed from the start of one sample call to the end of the next (two calls of about 1.8 s each plus the 0.5 s pause are enough). |
| `exit 42` / `exit 43` / `exit 44` | A file probe refused: the file is not a regular file or is too large (42), it ended early (43), or it grew while being read (44). These can have no error text. |
| `exit <other>: ...` | The probe interpreter failed; the redacted error follows. |
| `no exit status (<name>)` | No exit status came back. `panel_writer_unsettled` means the panel-side writer fence could not admit the command, for example because its lock was busy, its generation did not match, the command channel could not be opened, the generation could not be read, or the child command could not be started. `concurrent_panel_writer` means another writer started on the same session. Any other error is named only by its class, for example `TimeoutError`. |
| `exit -1` | The command was interrupted before it finished. |
| `<component> <ActiveState>/<SubState>` | That unit (`bridge`, `wifi_watchdog` or `bus_watchdog`) was still starting, stopping or `unknown` at the end of the sampling window. |

On a fresh onboarding (`Add Brilliant panel`) refusal with `snapshot_probe_failed`,
Home Assistant logs one secret-free warning naming the allowlisted probe `step`
(`layout`, `environment`, `version`, `bridge_unit`, `wifi_unit`, or `bus_unit`),
`exit_status`, `transport_error`, and `reason` (`not_symlink`,
`is_enabled_unexpected`, `systemctl_show_failed`, `systemctl_show_malformed`,
`deadline_exceeded`, `call_timeout`, `sample_gap`, `file_invalid`,
`file_short_read`, `file_grew`, or `unsettled_service`), and records the same
bounded object under `add_panel_blockers.last_failure.probe_detail` in
diagnostics (#406). No addresses, credentials, or raw command output are
exported in onboarding diagnostics or logs. Discard proofs also pick up the
probe's stderr token alongside exit codes 41–46 (for example
`exit 46: call_timeout`, alongside their existing redacted-stderr fallback).

If Add Brilliant panel is interrupted after activation but before Home Assistant
created the panel entry, the execution journal stays at an onboarding phase such
as `pending_config_commit` with an `armed` baseline. Automatic recovery rolls it
back using the address and root password recorded at the time. When that
recorded access no longer works (for example the panel's DHCP address or root
password changed), recovery fails with a typed code (`recovery_connection_failed`,
`panel_authentication_failed`) on every restart, and the journal blocks other
panels' updates and canary actions with `provisioning_recovery_required`.

Settle it with fresh authority, not by deleting storage:

1. Download diagnostics. Note `provisioning.name`, `panel`, `phase` and
   `last_error`, and confirm the retained baseline for that name is `armed`,
   `restore_requested` or `rollback_failed` (or `restored` while the journal is
   still `rollback_pending`; see below).
2. Start **Add Brilliant panel** and enter the panel's *current* address and
   root password. Home Assistant first fetches the host key and requires it to
   match both the journal's pinned key and fingerprint before the password is
   used. A different identity is refused with `panel_identity_mismatch`.
3. The **Roll back interrupted panel onboarding** step names the transaction,
   panel, host, fingerprint, phase and last error. Confirm it. Home Assistant
   restores the panel's recorded prior state from the journal (for a first
   install, the agent is removed and the panel returns to verified absence). The
   candidate identity comes only from the journal; the currently bundled release
   is not used, so upgrading the integration in between is safe.
4. On success the journal is cleared, the baseline is `restored`, and the flow
   continues with the existing explicit **Finalize restored onboarding baseline**
   confirmation (above), then normal panel setup.

This path is offered only while no HA configuration entry owns the pin or
transaction, no flow owns the transaction, and the journal is an install or
upgrade (or its own compensation) whose baseline is not soaking or finalizing,
and not `restored` before rollback began. Committed, soaking, managed-update and owner-requested rollback
journals are never eligible. Nothing is finalized, skipped or erased unless
restoration is verified. A failure leaves the journal and baseline in place with
a typed `last_error`; fix the cause and repeat.

The fresh password replaces the recorded one only inside the private execution
journal, so a Home Assistant restart during the rollback can resume it; it is
never written to retained baseline metadata and is cleared with the journal. If
Home Assistant restarts mid-rollback, the background runner retries with the
journal's recorded address. If that address is still unreachable, repeat steps
2-3. The baseline then reads `restore_requested` or `rollback_failed`, which this
path accepts.

If Home Assistant stopped after the restore was verified but before the journal
was cleared, the baseline reads `restored` (with its recovery deployment ID,
or a first-install undo to absence) while the journal is still
`rollback_pending`. The same Add Brilliant panel steps settle it. The panel is
not restored again. Home Assistant authenticates freshly against the pinned
identity, prunes the transaction-owned candidate and clears the journal, then
offers the explicit finalization.

Failures caused by the address or password entered in the flow are shown in the
flow only. They do not replace the `last_error` saved by background recovery. A
shell that cannot be built for an invalid or reassigned address reports
`recovery_connection_failed`; only key or pin evidence reports
`panel_identity_mismatch`.

## Interrupted update and writer ownership (#219, #285)

An explicit update owns one panel while it waits. The first fleet-lock acquisition
starts one 300-second retry window with at most five attempts. Connect and the
non-enrolling identity probe must finish within the first 120 seconds. Classified
transient failures before authentication or during that probe can back off.

Admission, baseline rehearsal and the original upload all count toward the
300 seconds. For example, 120 seconds of preparation followed by a 120-second
upload timeout leaves 60 seconds for backoff, reconnect, verification and
up to two retries of the bridge staging archive. The deadline limits retries only. It
does not interrupt normal deployment or rollback. The retry requires the same pinned writer,
armed baseline, active journal, incumbent identities and exact candidate.
It never repeats admission,
activation or a companion upload. An authentication failure, pin change, expired deadline,
unload, cancellation or changed candidate ends the attempt. HA rechecks the owner,
credential, component selection and pin, compares the requested version, ordinal
and digests, and compares the read-only probe to admission. MQTT availability
cannot commit a deployment. The observer requires matching panel, version and
fresh deployment ID, and a generation check must still succeed before commit.

During the same update, HA keeps the original archive in memory. On a permitted
retry, the panel reports the size and SHA-256 of its private staging file.
HA compares that digest with the same number of bytes from the original
archive. A match resumes at that byte, even if the last acknowledgment was
lost. A complete match needs no more data. A missing, oversized or mismatched
file starts a fresh transfer. A connection drop during that check is a
transient failure and uses the same retry budget. An unsafe file or a panel-side
inspection failure stops the attempt. The panel checks the entire archive before extracting it from the
same open file. A new install, including one after an HA restart, starts
fresh after normal admission and recovery checks.

Before rehearsal or capture, the initial read-only layout sampler can start
one fresh window on the same connection if a systemd call times out or the
sample spacing exceeds its limit. Malformed responses, interrupted SSH,
observed instability, or an exhausted sampling deadline do not qualify. The
retry consumes the existing attempt and time budget and checks the update
checkpoint, owner, pin, candidate, installed identities and absence of a
conflicting journal or retained baseline. It never repeats a file probe,
capture, rehearsal or activation. A generic `snapshot_probe_failed` alone
does not establish a timing failure or imply the update was retried. A
failed check before or after the retry keeps its own code, such as
`release_candidate_changed`, `provisioning_recovery_required`,
`baseline_retained_finalize_first` or `update_state_failed`. A fresh window
that observes instability keeps its own non-timing result.

For a pilot update the reconnect compares the original probe against the
admission and the exact captured deployment ID, including the pilot's authorized
rotation. An unrelated identity change still blocks replay. HA checks the
original active and retained records together, including during replay, and
refuses to adopt replacement evidence even under the same transaction ID.
The durable update request must still match its last checkpoint.

Before replacing an update request, HA checks for an active provisioning
journal and for retained records matching the selected panel or pinned key.
These checks run under the fleet lock, including when it is reacquired after
backoff. A new update cannot stand in for recovery, even if the installed
bytes now match the requested release. HA checks the request again after
fresh health and writer verification, before committing the deployment.

While a verified rollback is in `soak`, a repeated update, redeploy or
rehearsal is refused **before connecting**, even if the installed bytes might
already be current. Expect `baseline_retained_finalize_first`, not an unchanged
result. A single normal soak matching the panel, pinned key and fingerprint is
not a health fault and does not raise a new Repair. Preserve that rollback
until sign-off. Unmatched or ambiguous records still need investigation.

A selected watchdog's explicit command refusal and a lost command reply are
different. During a managed update, an uncertain watchdog upload, swap or
restart stops the update and enters guarded recovery. HA does not retry the
watchdog on the strength of a VERSION file. A confirmed restart failure can
still use the existing bounded fallback without redeploying the completed swap.
For `panel_writer_unsettled`, do not infer whether the original command ran.
Inspect the journal and retained state before taking any further action.

Cancellation stops forward progress. An `activation_pending` record alone does
not prove that the activation observer was acquired. Cancellation before that
observer is acquired can leave a journal for recovery without same-session
compensation. Once inside the managed observer's protected block, HA settles
compensation before releasing the operation lock, including on repeated
cancellation. A committed transaction is not rolled back on observer close.
If compensation fails, preserve the failed rollback
and its retained baseline. A restart may restore the predecessor; that is not
a successful update. Verify restoration and resolve the retained transaction
before requesting a fresh update. If the records disagree, stop and reconcile
them rather than starting a second writer or clearing storage. No automatic
retry of a capture with a lost publication reply is authorized.

On a legacy entry with automatic host-key trust enabled, a successful re-pin
saves the rotated key and ends the pending update with `update_owner_changed`.
Verify the physical panel, address and new fingerprint independently before
requesting another update. The new request must bind to the new pin.

The private per-owner HA file under `.storage/brilliant_mqtt.update.*` records the
request, candidate, audit ID, consumed attempts, deadline and stage. A verified
write precedes dispatch. Restart never restores permission to send an update.
A subsequent explicit update creates a new budget. The provisioning journal and
retained baseline remain authoritative for restoration. Preserve them through
transport loss, cancellation and failed persistence. Do not replay a swap or
activation, discard an unverified capture, or reuse an override. If the durable
stage is `publishing`, even an apparently successful admission can have a missing
acknowledgement. `update_audit_uncertain` blocks a new update. Preserve that
record and obtain operator review of the same audit ID in the panel's private
release records and any retained baseline. There is no automatic audit reset.
For `update_state_failed`, resolve HA storage integrity first. Runtime panel
diagnostics report stage, attempt, scheduled retry and classified failure.

### Reconciling a publishing record

1. Suspend deployment automation, stop HA and back up its private storage.
   Locate the exact `brilliant_mqtt.update.<sha256 of owner>` file by matching
   both `owner` and `panel` inside it. Record the request ID, audit ID and
   candidate identities. Leave other owners' files untouched.
2. Verify the panel identity and establish that writers and pending service
   jobs have settled. Check the provisioning journal, retained baseline and
   installed identities. Resolve any outstanding recovery first. In
   `/var/brilliant-mqtt/.release-identities/`, inspect
   `override-<audit>.json` or `auto-admit-<audit>.json`. Compare the
   transaction, panel, components and candidate digests against the request.
   Admission alone cannot confirm deployment. Preserve the panel record.
3. If the record is missing, require independent evidence that publication
   failed before dispatch or that no delayed writer can still publish and
   the incumbent is unchanged. If evidence conflicts or settlement, ownership
   or the installed state is uncertain, keep the block and investigate.
4. After an operator records the reconciled outcome, with HA still stopped,
   move only the matching HA intent file into a private archive outside
   `.storage` under its request ID. Retain the evidence and resolution
   together. Leave the journal and baseline intact. Start HA and request a
   fresh update with a new transaction and any required new approval.

### Panel exclusion

Both SSH adapters run each command and external SFTP server under the same
supervisor. It locks the private directory `/run/brilliant-mqtt-writer` with
Linux `flock` for at most five seconds of acquisition time. The descriptor
remains held while the child runs, including through a lost channel. A new
session observes the current generation under lock. Each dispatch must match it
under that same lock and publishes BUSY before launching a child in a separate
session. The supervisor alone holds the lock. It acts as a Linux child subreaper
and waits for the shell and all descendants, including background jobs, before
publishing the next generation. A stale or delayed dispatch fails before the
child runs. The local sender consumes its
token even on timeout. Recovery can only advance after acquiring the same lock
and matching the current generation. A timeout never authorizes lock-breaking.

SIGHUP and closed session pipes allow the command to finish. The supervisor
drains stdout and stderr in bounded chunks even after a write to SSH fails.
An explicit SIGTERM delivered to the supervisor requests termination of the
child process group. A surviving descendant still blocks recovery. After an
interruption or shell status of 128 or higher, the supervisor publishes a fresh
generation unknown to the interrupted session. Its queued rollback cannot run.
A new session must observe the generation and follow journal recovery.

If the supervisor dies before settlement, BUSY can survive until a panel
restart. HA reports a refused reboot as failed. Preserve all evidence, check
outstanding jobs and arrange a supervised manual restart outside HA if needed.
Never delete or replace the lock directory. The panel's volatile run directory
resets at boot, with the kernel boot ID as the initial
generation. HA still requires journal reconciliation. A session close alone
does not establish settlement. Older integrations, direct administrative shell
commands and independently queued systemd jobs are outside this protocol.
Do not mix writers during a rollout.

### Validation boundary

Run the simulated intermittent update matrix from the repository root with
`uv run --project ha --offline --frozen pytest -c ha/pyproject.toml ha/tests/test_intermittent_update.py`.
It combines connect, layout and archive failures against one attempt budget,
injects lost replies after publication and activation, and exercises stale
MQTT evidence, cancellation, failed restoration and HA restart. The restart
case uses a disposable filesystem, simulated service manager and a fresh
journal reader to check predecessor files after the bundled version changes.
These tests do not measure a real network, panel, broker or service manager.

Off-device tests exercise a real delayed swap, closed pipes with SIGHUP,
SIGTERM, orphaned descendants, stale dispatch after restore, interrupted
publication, persistence failure and cancellation. An AsyncSSH socket-pair
test exercises a minimal SFTP v3 handshake.

On 2026-12-12 the ARMv7 pilot exercised the supervisor and external SFTP
server in disposable storage. Recovery waited 2.86 seconds for an in-flight
writer, rejected a stale dispatch and preserved restored bytes after channel
loss and SIGTERM. In two more trials the client disconnected after 1,024
bytes and after all 90,112 bytes, before closing the upload. A pinned reconnect
using the original writer generation completed a byte-verified replay in
2.76 and 2.87 seconds respectively. Both trials removed their scratch data.
These trials tested transport settlement. They did not interrupt production
activation, reboot the panel or exercise every recovery stage.

For a new panel family, qualify the panel sshd's signal delivery, external SFTP
server path and session teardown, volatile `/run`, Python threading and
`ctypes`, Linux `PR_SET_CHILD_SUBREAPER` and flock support, CPU, peak memory,
free space, command latency, pending systemd jobs and reboot recovery on the
designated pilot. Exercise intermittent SSH at
capture, transfer, restart and health verification. Record the pilot evidence
separately, including the journal and verified restoration outcome. Network
root-cause investigation remains independent.
