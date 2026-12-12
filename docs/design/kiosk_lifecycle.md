# HA Kiosk lifecycle boundary (#237 / #239)

**Offline implementation, no approved panel.** The HA `KioskAdapter` has an
empty rollout table. The local `KioskHelper` requires a separately reviewed
firmware implementation, release inventory and independent service launcher.
There is no such production profile or launcher here. Never run upstream
`ha-kiosk-setup` as a substitute. See [release evidence](ha-kiosk-evidence.md)
and the [stock replacement design](component-plugins.md).

## Division of authority

- The HA plugin manager owns explicit per-panel consent, pinned SSH identity,
  catalog and revocation checks, verified staging, admission and the outer
  transaction journal. `KioskAdapter(shell)` implements `probe(panel_id)` and
  `apply(request, tree)`. A panel slug must match a compiled `Review` with
  the helper digest, architecture, firmware and allowed manifest digests.
  Revoking activation must retain the helper pin for stock handback.
- A future reviewed launcher at `/var/lib/brilliant-plugin-recovery/system/kiosk`
  must bind the **entire** helper and profile, not import writable bridge or
  kiosk code. The worker is the separate `brilliant_kiosk_recovery` package; it
  is never part of the bridge's `agent_payload`. `KioskService.dispatch` serves `probe`, `prepare UUID`,
  `submit UUID`, `result UUID` and a separately supervised `serve` process.
  The private recovery root (not the plugin tree) owns the journal, spool and
  lock. `serve` must be running before enrollment and independently restarted
  on failure. No install command runs inside the SSH session.
- A panel-local release review is keyed by panel, firmware and manifest hash.
  It fixes the artifact digest, version and exact file names, lengths and
  digests. Both uploaded and immutable staged trees are checked. The profile
  owns executable modes, sealing, no-actuation self-test, bounded staging and
  retention of the preceding release/config. Only a mediated build is eligible:
  no raw bus socket, microphone/camera, direct MQTT, credential or HA access.
  Do not grant based on self-reported kiosk JSON, discovery or availability.

## Required firmware behavior

The trusted firmware implementation must measure every `Evidence` field,
enforce bounded operations and verify the exact UI unit, respawn policy,
working rescue and offline wired control before takeover. `StockImage` carries
private canonical persistent and boot-local snapshots, route map and core
PIDs. An inactive or masked stock UI is ineligible for this fallback profile.
The independent rescue owner must be able to restore the image, not simply
enable the service. Same-boot restore requires exact snapshot equality;
reboot uses persistent policy only. Core PIDs are identity evidence, not
restorable state: each transaction binds the stock image to the core running
when it starts and requires those PIDs to stay unchanged until it ends. A core
restart while the kiosk is active is a regression that triggers handback; it
must not make that handback impossible. This includes a core auto-repair or
redeploy: plan for handback and a deliberate new enable, not lease renewal.

`fence(generation)` withdraws screen state, commands and retained discovery
before either transfer. `route_kiosk(generation)` commits screen-only routing
after probation. `route_stock(routes, generation)` restores native routing
after verified handback and returns false for outstanding retained cleanup.
These operations must reject stale epochs and leave loads, power, motion and
the protected bus untouched. Broker loss must not delay local stock recovery.
The watchdog must independently revoke access if the worker or its health
sampling stalls; the worker alarm is not a substitute for that watchdog.

Activation failure, interrupted handoff, revoked release or missing local
readiness leads to one fenced stock recovery, never automatic reinstall.
Explicit rollback requires a reviewed prior release. Disable retains the
installation. Remove and purge verify stock first, then require evidence that
both secret copies, releases and retained topics are gone; purge additionally
requires preferences removal. Cleanup debt blocks activation across restarts.
Missing results, mismatched transaction identity or a failed restoration are
not success. Keep the private recovery journal and require repair. `probe`
reports `repair_required`, never `stock`, until a handback is verified. Loss
of exclusive management fences the plugin, leaves stock untouched and records
repair instead of racing another writer. After a verified removal nothing is
suppressed: reboots and OTA only refresh identity, and a later `purge` only
deletes retained data.

If HA saved intent but the worker never took a baseline, `recover` can settle
that intent only after independently verifying stable stock, offline control,
exclusive management and an empty plugin runtime. It advances the journal
generation without touching services, routes or retained data. Missing images
for an installed release cannot use this path. If a retained-data purge was
interrupted, verified stock recovery returns `cleanup_complete=false`. The
removal obligation survives, so HA can offer cleanup again without admitting
another activation or allowing a core change.

## Supervision and deadlines

The worker arms its real-time interrupt from the same monotonic phase limits
the helper checks. Staging has 30 seconds with stock running, or four seconds
when an existing kiosk lease needs monitoring. Handoff has a separate 180
seconds including readiness within 90 seconds and at least 60 seconds of
probation. Readiness does not reset the handoff clock. Each handback gets a
fresh 180-second limit, including after an activation alarm. A late restore
is not proof of success. Missing terminal results require reconciliation.

An active record on supervisor restart or a health observation gap over five
seconds invalidates the lease. The worker fences and drains the candidate,
then attempts handback, never restarting a queued activation. These limits
do not qualify blocking firmware calls: an independent watchdog must enforce
lease expiry even if the worker cannot run or deliver a Python signal.

## Firmware drift and operator repair

When a baseline survives a profile change, the worker retires that baseline
before handback. It **never writes its files or boot policy to the new
firmware**, even if the profile label subsequently changes back. The private
image stays available as evidence until verified removal. The stock-only
transition table is empty by default. A future independent review must name
the exact panel, source and destination profiles and provide a read-only
`prove_stock_transition` implementation. This must authenticate the new vendor
files, prove prior operator policies and denies remain enforced, and exclude
surviving suppression. It is not a kiosk activation grant.

With that proof, the worker verifies a stable, already working stock UI and
offline control, and uses only the new inventory's native routes. In HA use
**Recover**, then **Remove** or **Purge**. Removal rechecks proof before
cleanup. Recovery alone does not release the core update block or allow the
old installation to be enabled.

Without proof, leave the kiosk stopped and the HA repair open. Preserve the
private journal, recovery service and baseline. Have an authorized operator
verify the current vendor firmware, stock UI, offline controls, ownership and
operator policy using the supported stock recovery process. Obtain a reviewed
transition and reconcile through HA before attempting another core change.
Do not clear the journal, replay a saved unit or force-enable a service to
dismiss the repair. No transition is qualified by these offline tests.

## Offline checks

```sh
uv run --offline --frozen pytest tests/test_kiosk_helper.py tests/test_check_kiosk_release.py tests/test_payload_parity.py
uv run --offline --frozen --project ha --python 3.14 pytest -c ha/pyproject.toml ha/tests/test_kiosk_adapter.py ha/tests/test_kiosk_status.py
```

These tests simulate the firmware boundary and SSH transport. They do not
qualify hardware, the real watchdog, broker outage timing or real OTA survival.
