# Preserve one obsolete fixed-layout rollback capture

`brilliant_mqtt.reconcile_capture` is a direct administrator action for a narrow
exception: a failed historical install left one **unused, unowned** capture, and
a later, healthy installation is independently established. It is not an update,
rollback, retirement, age-based cleanup or way to bypass an active canary. For a
known owner, use [normal canary recovery](canary-rollback.md) instead. If you
cannot account for the capture, **stop and preserve it in place**.

Loading the action in HA does not require a panel redeploy. Registration itself
makes no panel connection. No automation invokes this action. Each call contacts
one pinned fleet panel over SSH. Make the calls yourself as a signed-in admin
with responses enabled; do not use a script, automation, area or device target.

## Assemble a private dossier first

1. Pause concurrent updates, repair, retirement, uninstall and other writers,
   including other controllers. Verify the physical SSH fingerprint independently
   of the address. Match it to exactly one loaded HA update entity, panel slug
   and management identity. Verify current health, online MQTT metadata, live
   version, deployment and fixed-layout code, not just a retained message.
2. Reconstruct the failed operation from independent operational records. Prove
   the earlier rollback was retired, the failed attempt never used this capture
   for recovery, no owner or unfinished write remains, and a different deployment
   later succeeded. Check for historical and current deployment ID collisions.
   In the motivating case the marker fell 23 seconds into a 37-second failure
   window, with no retained row and a successful install about a minute later.
   No independent historical HA transaction or capture digest was available.
   Timing is corroboration only. Neither age, a consistent self-hash, nor a
   missing journal proves abandonment. The operator must attest to that history.
3. Independently verify and secure an **encrypted, recoverable backup** of the
   entire private capture. Bind the directory ID, SHA-256 of the exact bytes of
   `complete.json` and `baseline.tar`, archived deployment and panel slug to that
   backup. Verify the inventory, modes and hashes. Never paste archive contents,
   environment data, credentials, keys or raw HA storage into an action or ticket.
4. Compare bridge `code_digest` (not the tar hash) with reviewed public payloads.
   The only accepted historical agent is **0.11.4, ordinal 6** (bundled in
   integration tags `v0.12.0` through `v0.12.3`); the only admitted incumbent is
   **0.17.1, ordinal 13** (`v0.17.1`). Both must be `legacy_fixed`. Digests below
   are pinned in the action, not chosen by the operator.
5. Review HA recovery and update state. No active provisioning journal anywhere,
   same-panel retained record (even `soak`), ambiguous ownership, plugin takeover,
   unresolved recovery or address change is allowed. Unrelated retained rows must
   be clean, independently owned soaks with no overlapping evidence. The action
   does not contact other panels or qualify their physical health.
   An active rollback Repair blocks the action even if dismissed. HA can
   retain inactive metadata for a nonpersistent rollback Repair after restart.
   Only that history with a canonical transaction ID is excluded from the
   Repair check. All journal, identity and storage checks still apply. An
   inactive Repair alone cannot establish that a failed operation settled.

An absent target update intent requires **omitting** `intent_sha256`. The only
exception is the exact private, expired `connect` or pre-publication `admission`
checkpoint for this owner, panel and components. Its candidate must match
all three official component identities for `v0.17.2` (ordinal 14),
`v0.18.0` (ordinal 15), or exactly
the release bundled with the running integration. Pressing Update on the
affected panel after installing this build stops at admission with
`baseline_admission_occupied` and rewrites the checkpoint with that bundled
candidate. Wait for its deadline to pass, then hash the rewritten file. Use the
SHA-256 of the raw file, not a JSON reserialization. There must be no
transaction, attempt outside 1–5 or matching override/auto-admit audit on the
panel. Investigate the attempt independently; audit absence alone is not proof.
The action never modifies the intent. Never edit HA storage to qualify.

## Run in order

In HA Developer Tools → Actions, replace the placeholders. All IDs are distinct
32-character lowercase hex; hashes are 64-character lowercase hex. The SSH
fingerprint uses the unpadded `SHA256:` format. Keep the evidence unchanged.

```yaml
action: brilliant_mqtt.reconcile_capture
data:
  mode: preflight
  update_entity: update.example_agent
  fingerprint: "SHA256:<independently verified fingerprint>"
  deployment_id: "<current deployment>"
  historical_deployment_id: "<archived deployment>"
  capture_id: "<capture directory name>"
  manifest_sha256: "<verified complete.json SHA-256>"
  archive_sha256: "<verified baseline.tar SHA-256>"
  historical_bridge_sha256: "77082307e3d869ec7ab5342322da8a3bc96e2dc68ad95f4b30f240213fc027c0"
  current_bridge_sha256: "15d838190e2e12cc20a7d848f4e6d95afa2633f915da4e655c2053c55e98e1b9"
  intent_sha256: "<expired request SHA-256; omit this line if absent>"
```

- `preflight` is the source dry run. Require `status: eligible` and the exact
  `capture_id`. It does not grant durable permission or assert obsolescence.
- Only after independent review, set `mode: isolate` and add
  `confirm_unused_backup: true` under `data`. This explicitly authorizes moving
  the unused capture out of rollback storage. It repeats preflight, rechecks
  evidence in the fenced move command and verifies the result on the same
  session. Require `status: isolated` and the same ID. No update follows.
- `verify_only` checks the destination, **not** the source. Remove confirmation.
  Require `status: verified` and the same ID. This is the only next action after
  a missing or ambiguous move response. The two read modes do not move files or
  create a preservation directory; normal SSH writer-fence bookkeeping applies.

## What the move changes

HA reserves the manager, shared SSH lock and journal coordinator for dispatch,
rechecking owner, health, storage and authority. The panel must have exactly
`/var/brilliant-mqtt/.rollback/<capture_id>/{complete.json,baseline.tar}` with
private, singly linked regular files, the canonical fixed roots and limits, no
CA extra, selector, pins, second capture, temporary or restore debris. It hashes
the whole archive and validates members in memory, never extracting them to
disk. It recomputes archived and current bridge code and checks both identities,
environments, the stock live unit and running service.

The only move is Linux `renameat2(RENAME_NOREPLACE)` of the entire directory to
`/var/brilliant-mqtt-preserved/<capture_id>` on the same filesystem. Both parents
are synced. No overwrite, copy fallback, deletion, symlink, ignore list or
automatic restore exists. The destination parent must be absent or empty and
root-private. The preserved directory and parent are `0700`, files `0600`.
**The archive still contains MQTT credentials.** It occupies space outside the
managed tree and intentionally survives agent uninstall. Protect it and the
backup as secrets; the vault is not an active rollback source.

## Stop conditions and lost replies

- `renameat2_unavailable` means the libc symbol or kernel probe failed. The
  read-only probe cannot guarantee filesystem support. `capture_move_refused`
  means the no-replace syscall failed; an empty private parent may remain. No
  fallback is permitted. Hardware and filesystem support require qualification.
- Any evidence, ownership, health, busy, inventory or storage refusal means
  stop. Resolve through independent review, not a weaker check or forced update.
- After timeout, cancellation, reload, disconnect, `capture_move_uncertain`,
  `capture_session_uncertain` or any lost acknowledgment, **never replay isolate**.
  Wait for settlement and run only `verify_only` with the original evidence.
  A call is bounded to 300 seconds plus session cleanup; each panel proof has
  a 100-second alarm. A client timing out does not establish whether it moved.
- Verification requires an empty rollback directory and exactly the original
  capture in the private vault, with all proofs still valid. Both copies, neither,
  new captures or changed evidence require escalation. Keep all files and the
  encrypted backup; do not move anything back manually.

The physical rename removes the marker seen by normal update admission, core
repair policy, legacy mirror retirement and Hue CA relay **even if the reply is
lost**. There is no persistent HA interlock after this action. Keep other writers
paused until verified and reviewed. A subsequent update is a separate decision
and must create its own normal rollback protection.
