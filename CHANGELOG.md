# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.18.9] - 2026-12-29

Pre-release. Integration and panel agent 0.18.9 use ordinal 24. Voice stays at
0.1.1 and the separate preview client stays at 0.1.1. On the panel the bridge
itself changes; the bus watchdog, Wi-Fi watchdog and other components are
unchanged.

These fixes were verified in simulations and unit tests, not yet on a real
panel. The public stable release remains `v0.12.3` while live qualification
(#164) is outstanding.

### Fixed

- **Integration:** when fresh onboarding (`Add Brilliant panel`) refuses with
  `snapshot_probe_failed`, log a secret-free warning and record the allowlisted
  refusing branch (`step`, `exit_status`, `transport_error`, and `reason`) under
  `add_panel_blockers.last_failure.probe_detail` in diagnostics, matching the
  level of detail already provided for discard proofs (which now also pick up
  the probe's reason token alongside exit codes 41–46) (#406, #407).
- **Integration:** accept panel health reports as old as the panel's own resync
  window (capped at 3,660 s) and show a dropped update once without claiming it
  never started (#219, #403).
- **Integration:** allow a removed panel to be added again during its retained
  soak window, preserve its mesh opt-out, and reload the fleet cleanly; custom
  poll/resync intervals, feature overrides, and optional-component selections
  are not restored automatically (#226, #400).
- **Integration:** restart a running but offline bridge during a manual repair (#391, #402).
- **Agent:** a mesh leader without a usable mesh view now makes room for another
  panel based on mesh state, and can lead again once it has recovered (#390,
  #397, #399).
- **Agent:** continue bringing the panel online without Atmosphere (removing
  Atmosphere entities while it is not running) after repeated failed starts over
  two minutes (Atmosphere is off by default), bound virtual-slider startup, and
  harden rare silent-bus paths in sliders and the scene bridge (#391, #394,
  #396, #398, #401).

## [0.18.8] - 2026-12-24

Integration and panel agent 0.18.8 use ordinal 23. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. On the panel the bridge itself
changes; the bus watchdog, Wi-Fi watchdog and other components are unchanged.
In Home Assistant only the version changes.

The problem was reproduced in a simulation with several panels and random network
drops. It probably caused a 15-minute outage of all mesh lights in one home, but
that is not proven. The fix has not been tested on a real panel.

### Fixed

- **Agent:** mesh lights no longer stay unavailable for minutes after a panel with
  a poor connection briefly took them over and left `offline` behind. The panel in
  charge now corrects that within seconds. Before, it waited for its next resync, which
  is every 5 minutes by default and up to `resync_seconds` (#390).

## [0.18.7] - 2026-12-24

Integration and panel agent 0.18.7 use ordinal 22. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. On the panel the bridge itself
changes; the bus watchdog, Wi-Fi watchdog and other components are unchanged.
In Home Assistant only the version changes.

Both problems were found in a simulation in which the panel's message bus goes
silent. They are older than 0.18.6. The fixes have not been tested on a real
panel.

### Fixed

- **Agent:** with the scene bridge on, it no longer stops updating while it still
  shows as online when the message bus does not answer the request for the scene
  or mode list at the start of a session. The read now has a time limit, the rest
  of the agent goes on, and the lists are read again every 30 seconds until that
  works. The scene bridge is off by default.
- **Agent:** a message bus read that never ends, even after the agent has given
  up on it, no longer blocks the agent while it still shows as online. The agent
  usually goes offline within a minute and reconnects. If the old read still does not
  end, the agent's process restarts. It does not send the same read again while
  the old one is open.

## [0.18.6] - 2026-12-24

Integration and panel agent 0.18.6 use ordinal 21. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. On the panel the bridge itself
changes; the bus watchdog, Wi-Fi watchdog and other components are unchanged.

The integration problems were found by rehearsing the direct upgrade from 0.12.3
against a simulated panel. The two agent problems were found by reading the code
and confirmed in local tests. None of the fixes has been tested on a real panel.

### Fixed

- **Agent:** it no longer stays offline when the panel's own message bus does not
  answer while the agent connects to it. After 120 seconds it closes the session
  and tries again. Before, it waited without a limit: its process kept running, so
  **Repair bridge** could not help. Only restarting the service or the panel did,
  or the bus watchdog, if enabled, by rebooting the panel after about 30 minutes.
- **Agent:** closing a virtual slider that never finishes no longer keeps the
  agent offline ([#391](https://github.com/joyfulhouse/brilliant-mqtt/issues/391)).
  This affects only panels that use virtual sliders.
- Turning a panel watchdog off no longer blocks later work on that panel. Before,
  turning it back on, or updating the bridge while it was off, could stop with
  `release_identity_read_failed`. On a panel added through **Add panel**, turning
  it back on stopped with `release_identity_blocked`.
- Turning a watchdog on no longer reports success without installing and starting
  its service. This could happen on a panel that still runs the release from
  **Add panel**.
- Updating a panel whose watchdogs were installed before 0.10.1, and so have no
  `VERSION` file, no longer fails with `release_identity_changed` and rolls back.
- An older per-panel entry can now replace the healthy rollback point of its
  previous update automatically, as a fleet entry already could. Before, every
  update needed a manual finalize first.
- An update after an uninstall now also enables the bridge at boot. Before, the
  bridge did not start by itself after a panel reboot; only a repair turned that
  on.

## [0.18.5] - 2026-12-23

Integration and panel agent 0.18.5 use ordinal 20. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. Only the bridge changes on
the panel; the bus watchdog, Wi-Fi watchdog and other components are unchanged.
None of these fixes has been tested on a real panel.

### Fixed

- A mesh light or switch no longer disappears for up to 5 minutes after one odd
  bus read. When a read omits the load's writable `on` value, the control is
  still withdrawn at once, and the next good poll now restores its discovery
  and command subscription. Before, only the next resync did.
- A mesh command that spans a bus reconnect no longer ends the agent process
  when it finishes while that load's state is being published. The interrupted
  state is published again on the next poll.
- Each resync republishes the retained mesh `online` status, so mesh entities
  recover if the broker lost or overwrote it. Commands stay available meanwhile.
- A panel whose bus reports no mesh device publishes the mesh `offline` status
  once instead of on every poll.
- An accepted command that is cancelled before it is sent, for example because
  a bus read failed, is logged as a warning instead of only at debug level.
- When removing an unactivated onboarding baseline fails with
  `snapshot_probe_failed`, the refusal now says which probe branch refused:
  the panel probe's exit status (41, 45, 46 or a traceback), `no exit status`
  plus the error name for an SSH transport failure, timeout or busy panel
  writer lock (for example `panel_writer_unsettled`), or the unsettled unit and
  its state. The error name is an allowlisted writer code or the exception's
  class name, never its message. `docs/canary-rollback.md` explains each
  detail.
  Before, only the bare code was shown, so the cause couldn't be told apart
  (#214). The refusal itself is unchanged and the baseline is still kept.
- The release build now verifies the downloaded Python 3.11 interpreter
  against a pinned SHA-256 before extracting it, instead of streaming it
  into `tar`. The two Debian bullseye packages come from dated
  snapshot.debian.org URLs with the same SHA-256 pins, so the build keeps
  working after bullseye leaves the live Debian pool.

## [0.18.4] - 2026-12-18

Integration and panel agent 0.18.4 use ordinal 19. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. Only the bridge changes on
the panel (diagnostic receipt logging); the bus watchdog, Wi-Fi watchdog and
other components are unchanged.

### Added

- Add `tools/capture_slider_events.py`, a read-only helper for slider field
  reports. It subscribes to one panel's slider topics for a bounded window, or
  replays a timestamped `mosquitto_sub` dump or Home Assistant history export.
  It prints a redacted event sequence with millisecond offsets, the agent
  version, mode and windows, and checks for a single settled swipe followed by
  the intended multi-tap with no extra bottom tap. It never publishes or stores
  credentials (Refs #246).
- Integration diagnostics gain an `add_panel_blockers` section that states
  which condition blocks adding a panel again: an unfinished install journal,
  or a retained baseline whose panel is no longer configured. It also reports
  the last Add panel refusal with the condition it pointed to, such as an
  existing panel entry or a `snapshot_probe_failed` refusal with the unsettled
  unit's systemd state, plus the integration and Home Assistant versions. It
  has no addresses or IDs. See docs/TROUBLESHOOTING.md (#226).
- The panel agent logs a diagnostic-only `receipt_class` for each bus
  set-variables response: `changed`, `same_value`, `accepted`, `failed` or
  `unknown`. It is derived from the public schema's `modified_variables`
  shape. It never settles or confirms a write, and the mode path's
  conservative timeout is unchanged. docs/issue-142-mode-noop-evidence.md
  lists the on-panel capture needed to validate it (Refs #142).
- Add `tools/check_group_rx.py`, read-only, stdlib-only checks for the #173
  broadcast-reception recurrence watch. `rx` compares a panel's received
  packet and multicast counters over a bounded window. `neigh` summarises
  `ip -j neigh show` output on the broker host. Both print a compact
  pass/fail verdict without addresses, MACs or hostnames (Refs #173).

### Changed

- A failed managed update now reports the errno of the failure and the stage
  it occurred in, for example `(errno 113 EHOSTUNREACH)` during `connect`. This
  covers failures that are not retried and failures after the connection was
  made. The Repairs message, the update entity (`failure_errno`) and
  diagnostics (`update.errno`, `update.errno_name`) carry it. The panel address
  in the operating system's message is never included (#219).

### Fixed

- The changed-address rollback now accepts an `armed` agent update
  baseline that has no execution journal, such as the replacement left by
  an interrupted newer update during a soak. It requires the same identity,
  pin and fresh login checks as other changed-address actions. Finalize
  still refuses `armed` baselines; roll back and finalize the restored
  record explicitly (#353).

## [0.18.3] - 2026-12-18

Integration and panel agent 0.18.3 use ordinal 18. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. The v0.18.2 prerelease has
no installable assets, so this is the first installable release with the
0.18.2 changes below. Panel code is unchanged from 0.18.2 apart from its
version and ordinal.

### Added

- Add `tools/summarize_peer_churn.py`, a read-only summariser for an exported
  mesh-leader bus log. It reports native forwarding failures, connects,
  disconnects and link lifetimes per peer under aliases, never raw IDs, and
  can emit the `peer_window` record that `tools/check_responsiveness.py`
  accepts. Line patterns are configurable assumptions to validate
  (Refs #225).
- Add `tools/check_proc_start_clock.py`, a read-only, stdlib-only checker an
  operator can pipe to a panel's Python. It confirms that `/proc` start ticks
  divided by `SC_CLK_TCK` stay on the CLOCK_MONOTONIC timeline at process
  start, as the bus watchdog's crash-loop origin gate assumes. The JSON
  verdict contains no PIDs, process names or hostnames (Refs #143).

### Fixed

- The release build fetches the pinned armhf `libstdc++6` package from
  Launchpad's permanent archive with the same SHA-256. Ubuntu's rolling
  ports pool removed that build, so the v0.18.2 release workflow could not
  attach any assets. A test now rejects rolling Ubuntu pool URLs.

## [0.18.2] - 2026-12-18

Integration and panel agent 0.18.2 use ordinal 17. Voice stays at 0.1.1
and the separate preview client stays at 0.1.1. The bridge and the bus
watchdog both change, so an update replaces and restarts both.

Thanks to @jeffreywalton-gmail for re-checking the mesh switch report on
0.18.1 (#307), @rpmccormick for the stepped and gesture slider requests
(#246) and @zendick for the re-add report and screenshot (#226).

### Added

- Report an `external_host` category for a mesh monitor's external slider
  target: the leader's panel, another Control, a partner device, a Brilliant
  virtual device or other. The category is derived from data the agent already
  reads. It publishes no IDs and adds no controls or bus queries (#307).
- Stepped slider events now also report `previous_step` and a signed
  `step_delta`, so an automation can send the exact number of up or down
  presses. Slider events publish in input order even when a spring-back
  write is slow, and fine-grained stepped positions survive restarts
  (Refs #246).
- Resume interrupted bridge uploads from the verified byte offset during
  the same update. Home Assistant shows confirmed bytes, and the panel
  verifies the entire archive before extraction.

### Changed

- The inert kiosk helper and rescue unit templates now carry the design's
  section 8 resource ceilings: rescue 16 MiB, 1% CPU, 8 tasks; helper
  24 MiB, 2% CPU, 12 tasks; both `Nice=10`. The templates still have no
  install section and nothing enables them. Enforcement on a panel is
  unverified (Refs #283, #239).

### Fixed

- An interrupted update no longer tells you to finalize a retained rollback
  when the panel or MQTT is only briefly unavailable. Health checks before
  a newer update report `baseline_offline` or `baseline_health_unconfirmed`
  and keep the backup. The update entity shows the code, the action to take
  and the elapsed time of a long stage (`stage_elapsed_seconds`).
- The bus watchdog no longer counts the leftover marker of a single dead
  bridge process that started its own failure chain as crash-loop evidence.
  This removes the case from #143 where one process recovers, cannot record it and
  dies. Crash loops still qualify from the first replacement that inherits
  the chain, and live leased evidence is unchanged. Ship the watchdog with
  the paired agent as usual (#143).
- The bus watchdog no longer raises on a phase record whose writer
  generation has more digits than Python converts to an integer. Such a
  record keeps the earlier decision (#143).
- A newer panel update now verifies and records the replacement backup before
  removing the previous rollback point. A failed snapshot leaves the previous
  backup available. The panel needs enough space for both during this step.
- Add panel's confirm step no longer ends with an empty "Release override
  binding (only after identity refusal):" label. The label and its binding
  now appear only after an identity refusal produced a binding to review
  (Refs #226).

## [0.18.1] - 2026-12-15

Integration and panel agent 0.18.1 use ordinal 16. Voice stays at 0.1.1.
The separate preview client is now 0.1.1.

### Added

- Report the type and on-state category of an external slider target only
  when the current shared inventory contains its exact paired device and
  peripheral. Unmatched targets remain unknown. This adds no controls (#307).
- Add a local read-only inventory tool and an offline Chromium dashboard
  exercise over anonymous SSH streams. Neither grants display access.

### Fixed

- Queue panel updates one at a time in Home Assistant. The update entity
  shows queue position, stage, uploaded bytes, retry delay and outcome.
- Before a newer update, verify the running panel and its exact healthy
  rollback record, finalize that record and capture the current installation
  for rollback. Failed or ambiguous recovery still blocks installation.
- Retry an interrupted bridge staging transfer up to twice with backoff
  and the original verified backup. An uncertain activation is never replayed.
- Publish the bridge code, version and ordinal in one supervised command.
  Receive the complete configuration before replacing any live file.
  After connection loss, reconnect for rollback only after rechecking
  the pinned owner and journal, then verify the previous writer has settled.
- Keep mesh loads offline after a reconnect until the native subscription
  succeeds and a fresh inventory reaches the bridge. Wired controls remain
  available while the agent retries a failed mesh subscription.
- Allow capture preflight past inactive, nonpersistent rollback history
  after HA restarts. Active Repairs still block the action, including those
  dismissed in the UI. All ownership and backup checks still apply (#219).
- Recognize an expired pre-publication checkpoint from the exact 0.18.0
  release during reconciliation after an integration upgrade (#219).
- Include the repository's MIT license alongside `manifest.json` in the HACS ZIP.

## [0.18.0] - 2026-12-13

Integration and panel agent 0.18.0 use ordinal 15. Voice remains 0.1.1.
The bridge and bus watchdog both change, so an update replaces and
restarts both.

### Fixed

- Named retirement and update admission now prove that the rollback slot
  holds only the expected capture. An unowned or unexpected capture stops
  the update with `baseline_admission_occupied` or
  `baseline_inventory_ambiguous` and is preserved (#219).
- A lost reply while retiring a rollback at a changed address now leaves a
  manual-only record that needs a fresh explicit action, even after the
  address reverts. Duplicate host aliases block retirement (#219).
- A recovered bridge that cannot clear its bus marker can veto that exact
  attempt on a separate Linux tmpfs. The watchdog and replacement bridge
  honor the veto even if they missed the lease release (#143).
- A relayed watchdog restarts only when its code was replaced.
- Virtual sliders keep settled events and newer positions when a hosted
  write is delayed, and a stale bottom-out no longer emits a phantom tap
  (#246).

### Added

- `brilliant_mqtt.reconcile_capture` is an administrator action to preview,
  preserve without overwriting and verify one narrowly qualified historical
  rollback capture. It never deletes and never retries automatically. See
  [capture reconciliation](docs/capture-reconciliation.md) (#219).
- An offline peer-window correlator for responsiveness traces separates
  owner-specific forwarding errors from coincident churn (#225, #164).
- The room renderer link authenticates with pinned mutual TLS 1.3 over an
  injected private stream. No listener or production grant is added (#283).
- Kiosk rescue checks the accepted image against independently observed
  stock state and an acknowledged handoff. Launch remains disabled (#239).
- Release packaging requires matching integration and agent versions.

## [0.17.2] - 2026-12-12

Integration and panel agent 0.17.2 use ordinal 14. Voice remains 0.1.1.

### Fixed

- A new update cannot replace an interrupted recovery or repeat a completed
  capture after a lost reply. An uncertain watchdog write stops the update
  instead of replaying the command. See [recovery](docs/canary-rollback.md).
- A retained rollback now blocks even an otherwise unchanged update, redeploy
  or rehearsal before connecting. A single matching healthy soak returns
  `baseline_retained_finalize_first` without raising a new Repair. Keep it
  until sign-off and finalize only the verified named record before updating.

### Added

- The [offline room preview](docs/design/room-renderer.md) exercises a
  supervised renderer, relay and simulated display with local return. No
  panel is approved for takeover and no stock UI launcher is distributed.

## [0.17.1] - 2026-12-12

Integration and panel agent 0.17.1 use ordinal 13. Voice remains 0.1.1.

### Fixed

- The opt-in incumbent rehearsal now allows 90 seconds for the post-health
  snapshot, including the service sampler and all file probes. Release identity
  checks have a separate 60-second limit. Managed update errors distinguish
  observation, snapshot and identity failures. No candidate is installed
  unless the exact post-restart state is verified. The pilot remains off by
  default. See [the canary procedure](docs/canary-rollback.md).

## [0.17.0] - 2026-12-12

Integration and panel agent 0.17.0 use release ordinal 12. Voice stays at
0.1.1. Retain the previous verified payload and rollback record.

### Added

- Assign a room dashboard to one physical panel in Advanced options. This
  saves a plan only. The [portrait example](docs/examples/room-dashboard.md)
  and [offscreen preview](docs/design/room-renderer.md) do not take over the
  display. No real replacement profile is approved.
- Administrators can explicitly select a single update for incumbent health
  rehearsal. This is a real update, not a dry run. See the [operator
  procedure](docs/canary-rollback.md) before using it.

### Fixed

- A managed update may repeat one read-only layout window after a classified
  timing failure, before rehearsal or capture. A generic snapshot error does
  not grant permission to retry.
- The standalone kiosk recovery worker bounds activation and stock recovery
  separately and refuses to replay retired files after firmware changes.

## [0.16.0] - 2026-12-12

The integration and panel agent use ordinal 11 for agent release 0.16.0.
Voice stays at 0.1.1. Retain the previous verified payload and rollback record.

### Added

- Configure > Advanced > Managed plugins now supports per-panel consent,
  pinned installation, update, rollback, disable, verified removal and purge.
  Opting in does not install anything. No replacement has qualified yet.
- Added a standalone kiosk recovery worker and screen routing for offline
  qualification. Neither is enabled on a panel. The stock UI stays in control.
- Offline checks distinguish measured responsiveness from missing evidence and
  reject unknown Hue event references rather than counting them as regressions.

### Fixed

- Update retries and compensation verify ownership of the original journal
  and retained baseline. The opt-in incumbent rehearsal handles interruption
  during restart. Re-add sampling gives late startup time to settle.
- Smart Switch discovery withdraws obsolete controls when the load type
  changes and no longer assumes that an unknown load can dim.
- Slider verification checks the switch configuration peripheral. New touches
  and spring-back writes no longer discard already classified gestures.
- The read-only i350 diagnostic no longer treats truncated or wrong-endian
  ELF headers as AArch64 evidence or includes exception messages in bus import
  failures. Experimental per-panel opt-in is unchanged (#155).
- After observing read-only or unknown marker storage, the bus watchdog no
  longer treats a restored older marker as fresh crash evidence (#143).
- Plugin metadata validation (offline only, no plugins ship) now models typed
  systemd edges. A stock replacement can share ordinary boot prerequisites with
  the bus, while untyped edges and every effect on core still fail closed.
  Replacement mutation scope is limited to the unit's own files, drop-ins and
  enablement links. Catalogs bind each plugin ID to one publisher identity and
  each artifact to one release. Core component names are reserved, conflicts
  must be plugin IDs, and display takeover requires a stock replacement
  (Refs #283).

## [0.15.0] - 2026-12-12

Integration and panel agent 0.15.0 use release ordinal 10. Voice remains at
0.1.1. Keep a rollback baseline until the new installation has been verified.

### Added

- Manage bundled watchdogs and Hue CA recovery from a panel's component
  catalog. The read-only kiosk status action can inspect an existing kiosk.
  Neither feature replaces the stock panel UI.
- Mesh write diagnostics distinguish a native acceptance from an unknown
  result while the 80-second observation window runs. Smart Switch diagnostics
  report why a motion-capable load lacks a writable control.

### Fixed

- Interrupted bridge archive uploads can retry once before the swap after
  verifying the writer, journal, baseline and release. Interrupted child
  processes invalidate queued writes.
- Re-adding a panel after staged onboarding cleanup now offers a separate
  verified discard step. An ownership change stops removal.
- Fixed slider feedback during bottom contact and mode changes. Mode
  timeout messages distinguish panel confirmation from MQTT delivery.
- Experimental i350 installation checks the native bus service and observer
  before staging. The existing per-panel opt-in still applies.

## [0.14.0] - 2026-12-11

The integration and agent both use version 0.14.0 at release ordinal 9. Voice remains
at 0.1.1. Check automations reading slider mode before updating. The published
value for a continuous virtual dimmer changes from `virtual` to `virtual_dimmer`.
Both values remain valid in commands and configuration.

### Added

- Added stepped and spring-back slider modes and gesture feedback (#246).
- After a verified panel address change, use the explicit named finalize or
  rollback action for a retained baseline. Interrupted manual actions stay
  manual. See [canary rollback](docs/canary-rollback.md) for recovery (#259).
- Added offline component bundle inspection and a disabled-by-default pilot
  rehearsal. Atmosphere is experimental and ships with activation and voice off.
- Added read-only payload and installed component identity comparisons for
  legacy layouts. The [qualification guide](docs/reference/release-qualification.md)
  distinguishes fixed-layout updates from conversion during onboarding (#164).

### Reliability

- Mesh command readiness now waits for current subscriptions after reconnect.
  Capacity overflow and uncertain inventory suspend new mesh writes.
- Improved re-add and experimental aarch64 consent errors, blocked outbox
  reporting, and watchdog recovery when a marker cannot be truncated.
- Panel updates now check mutation generation support before enrollment.
  A stale writer cannot resume after recovery takes ownership. Ambiguous
  operations still require explicit recovery (#285).

### Fixed

- Expose type 46 mesh switches when the load advertises its own writable
  binary power control. Honor disabled dimming and leave motion-only devices
  alone. The affected installation still needs confirmation (#307).
- Serialize mesh availability across polling, recovery and leadership changes.
  Explicit whole-device deletion retires loads. Empty inventories preserve them.
- A mesh light or switch write that takes longer than the 5 second bus
  deadline no longer publishes the old state as truth (#225). Previously the
  next poll treated the mirror's pre-write value as a contradiction, and the
  bridge never learned the write's late outcome. A late acceptance then had
  no 80 second confirm hold, which reopened the false-state window from #46.
  While the native write is still running, differing observations are now
  ignored. A late failure publishes `failed` with the observed state. A late
  acceptance synchronously starts a full 80 second confirm window, fenced
  against older captured snapshots and independent of MQTT publication
  delays. Confirmation freshness uses native capture time, and a reconnect
  retires evidence from the prior native session. A newer contradiction at
  the deadline cannot be overwritten by an older match. Success at the
  caller-timeout boundary retains its receipt and acceptance fence. A late
  timeout or cancellation resumes normal contradiction handling. A fast native "No
  response received!" timeout is still contradicted on the next poll. The
  peer churn that makes these writes slow is native firmware behaviour and
  is not changed here.

## [0.13.1] - 2026-12-11

Prerelease candidate with bundled agent 0.12.1, release ordinal 8 and
unchanged voice payload 0.1.1.

### Fixed

- Broker validation now returns to the form with an error when Home Assistant
  MQTT is unavailable, avoiding a loop that could freeze Core during setup or
  broker changes (#304, also shipped in stable 0.12.3 for #303).
- Mesh binding admission now requires a reliable report for that peripheral or
  a complete read before adding a load or changing its command capabilities.
  Copied notification entries can refresh known values and names without
  turning a sensor into a writable load (#300, Refs #225).

### Internal changes and documentation

- Added plugin manifest and catalog validation. The internal option defaults
  to off, the catalog is empty and there is no plugin installation or
  execution support (#293).
- Added regression tests for concurrent panel updates (#299).
- Documented how to handle a network address change with a retained canary
  baseline (#298). Automatic baseline relocation remains a proposal (#290).
- Documented the proposed mesh availability design (#302). Mesh capacity and
  availability work (A2, #301) is held and excluded from this prerelease.
  Live validation remains open under #225.

### Upgrade

**Before restarting Home Assistant**, check automatic repair. It defaults
to on. Repair preserves installed agent code but can install missing code
if no retained baseline or other admission check blocks it. Until the pilot
check passes, turn off automatic repair on affected armv7 panels and defer
operations that could install missing agent or watchdog code.

Before installing this agent on any armv7 panel, including the pilot and
first-time Add panel, complete the designated pilot's read-only
[controller-binding check](docs/brilliant-panel/i350-support.md#pre-release-check-on-the-existing-fleet).
Keep existing rollback baselines through the agreed soak and finalize each
named baseline only after sign-off, before the next agent update on that
panel. Watchdogs with unchanged code can retain their prior version and
ordinal. See the [canary procedure](docs/canary-rollback.md).

## [0.13.0] - 2026-11-26

Prerelease candidate. This release updates the Home Assistant integration to
0.13.0 and the bundled on-panel agent to 0.12.0 with release ordinal 7. The
agent minor version includes the new optional features below as well as the
watchdog, outbox and screen-brightness fixes. The separate voice payload stays
at 0.1.1. Installing the integration alone does not update panel code; use the
panel Update entity or a canaried redeploy deliberately, pilot panel first.
Before installing this agent on any armv7 panel (including a first install),
complete the read-only controller-binding check in
`docs/brilliant-panel/i350-support.md` on the designated pilot. Then observe
and finalize the retained baseline before a wider rollout. The integration
prerelease and its HA-side baseline recovery can be used without updating
existing panel code.

### Added

- Virtual HMI / detached sliders for wired faceplates and BLE mesh switches:
  virtual dimmers, single/double/triple-tap and gesture events, with saved
  original slider bindings and mesh-leader-only binding writes. Configure
  `VIRTUAL_SLIDERS_JSON` explicitly; existing sliders are unchanged by default
  (#249).
- Opt-in panel camera snapshots and TV Ambilight sampling
  (`AMBILIGHT_ENABLED=1`), with an HA camera, capture button, sampling switch,
  dominant-color sensor, crop controls and a 0.25–10 second polling interval.
  Capture requires current, unambiguous panel privacy-off evidence. Images
  are published without retention; disabling the feature retires its owned
  discovery and retained state (#279, from #251).
- Experimental, per-panel opt-in for aarch64 / i350 panels during Add panel.
  Official support remains armv7l only; the architecture gate is unchanged
  unless that panel's opt-in is checked (default off). Voice is refused on
  aarch64. The i.MX6 Wi-Fi last-resort reset requires a positively bound
  `mmc1` controller (same guard as #230).

- A read-only panel diagnostic,
  `scripts/brilliant-panel/panel_diagnostics.sh`, reports the architecture,
  firmware, Python, message-bus library (import and ELF machine), storage,
  Wi-Fi hardware and Hue CA path facts that are needed before another panel
  architecture can be qualified. It writes nothing, never connects to the bus
  and reads no secrets. Brilliant i350 (aarch64) panels remain experimental and require
  explicit per-panel opt-in. See `docs/brilliant-panel/i350-support.md` for the
  qualification gates (#155).

### Fixed

- Screen brightness now exposes the full panel bus range of 0–15, allowing
  values above 10 without an unknown entity or clamping writes at 10 (#258).
- Virtual slider backups remain durable until read-back confirms restoration;
  failed or superseded restoration keeps the binding available for retry
  (#269).
- Add panel checks panel-side broker DNS/TCP reachability before arming a
  baseline. Broker settings reject HA-internal add-on addresses and loopback,
  explain the attempted endpoint and connection failure, and offer explicit
  removal of verifiably idle Add panel flows. Name and confirmation steps
  expire after 15 minutes when provisioning has not started (#252).
- A bridge that recovers its local bus but cannot record that success in the
  phase marker no longer leaves a stale failed-attempt record behind. If
  atomic replacement, in-place rewrite and unlink all fail, the bridge empties
  the marker through its exclusive lease before releasing it, so the bus
  watchdog cannot later mistake a recovered-then-dead bridge for a native crash
  loop, even after a watchdog restart. A failed bus attempt never empties the
  marker, so genuine crash-loop recovery (#133) is unchanged. The lease stream
  is now unbuffered so no stale bytes can be written back after the truncate.
  This addresses [#143](https://github.com/joyfulhouse/brilliant-mqtt/issues/143),
  except when the kernel refuses the truncate or the bridge dies in the few
  system calls between the successful read and the truncate; see
  `docs/issue-143-lease-revocation.md`.
- The bus watchdog no longer counts a dead bridge's stale bus attempt as
  crash-loop evidence when the marker's filesystem is read-only, or when its
  writability cannot be determined. A live bridge that holds its lease still
  counts. This matters only for non-default setups: the marker defaults to
  tmpfs under `/run`, which no shipped unit makes read-only.
  ([#143](https://github.com/joyfulhouse/brilliant-mqtt/issues/143))
- The Wi-Fi watchdog's last-resort GPIO/usdhc Wi-Fi reset is i.MX6-specific.
  It now requires the `mmc1` alias target to be bound to `sdhci-esdhc-imx`;
  driver registration alone is insufficient. Without binding evidence the
  reset is skipped and logged as a warning, and the guarded reboot still runs
  (#155). Production binding evidence on the armv7 pilot remains an agent
  installation prerequisite, including for prerelease deployments.
- Voice upload, configuration, enable and restart on a panel that is not armv7l
  now fail with a clear "armv7l-only" error before changing the panel, including
  repair of an existing payload and wake-word updates. Inspection and removal
  remain available (#155).
- One scene or mode outbox frame that the broker always disconnects on (for
  example, one over an operator `max_packet_size`) no longer wedges the outbox
  and tears the MQTT session down every few seconds. A disconnect counts
  against the in-flight record only if it comes within 2 seconds of sending it,
  in a session where an earlier QoS-1 publish was acknowledged. After 3 such
  disconnects in different sessions spanning at least a minute, the record is
  quarantined. The outbox then halts: the record is no longer sent and nothing
  is sent past it, so the panel stays online. The evidence is persisted in a
  sidecar next to the outbox state file, which older agents ignore, and a
  successful delivery clears it. Scene and mode status report
  `outbox_quarantine`, or the transient `outbox_blocked` when a drop could not
  be attributed. Either way scene and mode entities are unavailable and Home
  Assistant refuses scene and mode commands, while device state, discovery and
  device commands keep working.
  The bridge meta `diag.outbox` object names the record by key, kind, size and
  SHA-256, never by contents. With the agent stopped, run
  `python3 -m brilliant_mqtt.outbox_admin` on the panel to list, release or
  discard the record. Release and discard require the payload hash and are
  written to an audit log first. The deployed broker defaults cannot produce
  this wedge. See
  [the #113 contract](docs/issue-113-outbox-quarantine-contract.md).
  ([#113](https://github.com/joyfulhouse/brilliant-mqtt/issues/113))
- Installed panels now receive `service_crash_looping` when the bounded service
  snapshot detects an auto-restarting bridge or watchdog, before candidate
  mutation. Issue #226's screenshot establishes `snapshot_probe_failed`; a crash
  loop remains an inferred cause pending reporter/pilot validation. Refs #226.
- A failed post-capture re-snapshot retires only its own unused rollback baseline
  before propagating the typed error. Failed cleanup reports
  `baseline_capture_interrupted`; recovery artifacts must be preserved.
- Core-service stop handles activating and deactivating units before checking
  for a settled state. Baseline finalization preserves foreign or symlinked pins.
- Service sampling adds about 27 seconds to an installed-panel add/update and
  about 14 seconds to rollback verification. Recovery and supported HA uninstall
  guidance is in `docs/TROUBLESHOOTING.md` and `docs/canary-rollback.md`.

- Removing an unactivated onboarding baseline now checks candidate release
  paths with `os.path.lexists`, which older panel Pythons provide. A failed
  proof logs the stage (snapshot section, verify, check_restored kind,
  candidate present, or command exit and redacted stderr) and shows that
  short reason on the form.
- A failed journal or retained save now logs the exception class, redacted
  message, and traceback, and keeps that redacted cause on `journal_failed`.
  Diagnostics include the same redacted `storage_error`. Passwords, host
  addresses, SSH keys, and fingerprints are removed before logging.
- A failed provisioning-journal save no longer leaves an armed, ownerless
  rollback baseline. The journal payload is checked for an exact JSON
  round-trip before that baseline is written, and a disk failure after the
  arm removes the baseline again when the journal did not become durable.
  Add Brilliant panel can clear an already stranded `armed` / `staged`
  baseline that has no execution journal and no panel subentry, after the
  panel still matches the capture and no candidate release directory exists.
  The recovery is regression-tested against an actual 0.12.2 retained-record
  format: upgrade the integration, use **Add Brilliant panel**, authenticate
  the affected panel again, and confirm the named unactivated-baseline discard
  only when offered, to run the panel proof before discard. Continue only on
  success. Use onboarding rollback only if offered for the journal, then
  finalize its verified restored baseline. Preserve recovery records
  if proof refuses; do not delete HA storage or target another panel's canary
  actions (#248, #272, #284; Refs #282).

### Known Limitations

- aarch64 / i350 remains experimental. OTA persistence of `/var` and HA Control
  remain unverified; voice is armv7l-only. Positive i.MX6 controller-binding
  confirmation on the armv7 pilot is still outstanding and must precede any
  installation of this agent on armv7 panels (#155, #230, #281).
- Cancelling an onboarding confirmation request while it waits for storage
  releases its busy marker but may leave its idle-expiry timer unset. No
  install starts; remove the idle flow explicitly from broker settings if it
  blocks a broker change (non-blocking LOW from #252).
### Documentation

- Updated [one-panel broker-handshake troubleshooting](docs/TROUBLESHOOTING.md)
  and its limits on ARP attribution (#227, #263), plus the
  [upstream diyHue event-reflection proposal](docs/brilliant-panel/diyhue-event-reflection-proposal.md)
  and qualification/sample-count guidance (#228, #264). These are guide changes,
  with no new upstream event-reflection runtime in this release.
- The component-plugin and stock-service replacement design is documentation
  only; this release does not implement a plugin system (#288, Refs #283).
- Added the [serialized mesh-write settlement design](docs/design/mesh-write-settlement.md),
  with observation, completion and publication ownership rules and regression
  requirements. This release does not implement that design (#287, Refs #225).

## [0.12.2] - 2026-11-17

This is a Home Assistant integration release only. The bundled on-panel agent
stays at 0.11.4 with release ordinal 6, so panels need no update.

### Fixed

- Panels added through the fleet Add panel flow can now enable Hue CA
  recovery. They start with no per-panel feature overrides, so they had no
  diyHue CA certificate. Turning on Hue CA recovery then failed with the generic
  "Hue CA recovery operation failed: panel component operation failed" until an
  operator set a per-panel certificate. The fleet now has one optional diyHue CA
  certificate (Configure > diyHue CA certificate). It is validated as a public
  PEM chain and inherited by every panel without its own non-blank override.
  Rotating the fleet CA is therefore one change. Explicit per-panel overrides
  still win. While Hue CA recovery is enabled on a panel that inherits the fleet
  certificate, changing that certificate is refused until recovery is turned off,
  as already happens for per-panel overrides. The per-panel Overrides guard now
  compares the effective certificate, so clearing an override that matches the
  fleet default is allowed. Diagnostics report the fleet certificate as redacted,
  as they do for the broker CA.
- Enabling Hue CA recovery with no certificate available, either per panel or
  for the fleet, now fails before contacting the panel. The new
  `hue_ca_cert_missing` error says where to set one.
- The legacy-to-fleet migration now sets the fleet diyHue CA certificate when
  every legacy panel has the same valid one. Panels added afterwards inherit it.
  Per-panel copies are kept, and the migration never chooses between differing
  certificates.
- Hue CA changes and Hue CA installs no longer race. Saving the fleet diyHue CA
  certificate now waits for any in-progress panel component operation, then
  re-reads the fleet and every panel before deciding. Hue CA installs and the
  post-OTA re-install take the certificate from the stored fleet and panel
  settings while holding the same lock. They no longer read a runtime copy that
  might not yet reflect a just-saved change. The certificate a panel receives
  therefore always matches the stored configuration.
- CA certificates are now checked as real X.509 certificates, not just PEM
  framing. Every block must be strict base64 of one parseable certificate. The
  same check covers the broker CA form and the stored broker CA, the fleet and
  per-panel diyHue CA fields, the stored fleet diyHue CA, and migration.
  Placeholder text, invalid base64, non-certificate or truncated data, and any
  private key are rejected. Real certificate chains stored by earlier releases
  still load, and a fleet without a custom broker CA is unaffected.
- Certificate checks no longer silently drop whitespace. The input must be pure
  ASCII, with `\n` or `\r\n` line endings, and only empty lines around
  blocks. Non-breaking or zero-width spaces, Unicode line separators,
  indentation, trailing spaces and lone carriage returns are rejected. Before,
  such text was saved and uploaded, and the panel's Hue CA tool then failed on
  every run. A diyHue CA must now be exactly one certificate, because the panel
  tool matches a single certificate. It is saved and deployed in canonical PEM:
  LF line endings, re-encoded 64-column base64.

## [0.12.1] - 2026-11-17

This is a Home Assistant integration release only. The bundled on-panel agent
stays at 0.11.4 with release ordinal 6, so panels need no update.

### Fixed

- Home Assistant 2026.10+ compatibility with the single-owner device registry
  ("device split"). HA now keeps each panel's MQTT-discovery device and the
  management entities' device as two linked records that share the
  `("mqtt", "brilliant_panel_<slug>")` identifier. Panel actions (`repair`,
  `redeploy`, `uninstall`, `reboot`, `canary_rollback`, `canary_finalize`)
  targeting a panel device, or an area holding it, now resolve the panel from
  either record. A pre-split device ID kept in an old automation still works.
  Before this fix, targeting the MQTT-discovery record silently did nothing, and
  canary recovery rejected it. Each panel runs once even when several of its records
  are targeted. Target resolution also no longer reads the deprecated
  `DeviceEntry.config_entries_subentries`, which logged a warning on every
  device-targeted call. HA 2026.6–2026.9 behaviour is unchanged, and CI now
  also runs the integration suite against HA 2026.10.4.
- A panel is selected through its MQTT-discovery identifier only when the
  targeted device is owned solely by the MQTT integration. On HA 2026.10+ a
  device from any other integration that reuses a panel's identifier selects
  nothing, including through an area; before, it could run destructive actions
  such as `uninstall` on that panel. A device naming several panels is rejected
  instead of fanned out.
- Targeting one of a panel's MQTT-discovery entities (for example its light)
  now selects that panel through the entity's device, on every supported HA
  release. Before, such a target silently did nothing, and canary recovery and
  single-panel `redeploy` overrides rejected it.
- `run_scene` and `set_mode` accept an entity, device, or area target that
  resolves to exactly one panel, using the same validation. A `panel` slug
  given together with a target must name the same panel. Without a target,
  the slug or the configured scene panel applies as before.

## [0.12.0] - 2026-11-16

This release updates both the Home Assistant integration and the bundled
on-panel agent. The agent moves to 0.11.4 with release ordinal 6 because it now
carries the motion passthrough change below. Panels on 0.11.3 will offer an
update through their Update entities. Install it deliberately, pilot panel
first; installing the integration alone does not touch panels.

### Added

- Opt-in native BLE mesh motion passthrough on the agent
  (`MOTION_NATIVE_PASSTHROUGH`). Switches whose motion thresholds are
  calibrated above the factory floor publish the hardware `movement_detected`
  value with motion scoring off. Optional `MOTION_DEFAULT_HIGH_THRESHOLD` /
  `MOTION_DEFAULT_LOW_THRESHOLD` are applied at enforcement time and never
  persisted. Default behaviour is unchanged.
  ([#250](https://github.com/joyfulhouse/brilliant-mqtt/pull/250))
- `brilliant_mqtt.migrate_to_fleet` action: consolidates legacy per-panel
  entries into the singleton fleet entry with one panel subentry each, so a
  legacy install can add new panels. It runs only when an operator calls it,
  dry run is the default, and the response is secret-free. Panels are never
  contacted. Every slug, mesh priority, entity ID, entity unique ID, and MQTT
  device association is preserved. Conflicts block the whole plan and are
  reported by field, code, and entry title, never silently fixed. Duplicate
  positive mesh priorities are one example. A private journal makes the
  migration restart-safe: before the commit point it reverses exactly; after
  it, startup recovery finishes removing the sibling entries. The journal is
  the single source of truth: an atomically written file whose every write is
  re-read. Startup re-applies its target until a later startup confirms that
  the loaded state matches, so nothing relies on Home Assistant's lazily
  written stores or private storage APIs. A setup fence and blocked
  reconfigure/options flows keep legacy and fleet runtimes from ever starting
  side by side, or being edited, while a migration is unresolved. Every planned
  panel's runtime must start before the commit. Restored legacy entries start
  without contacting their panel until a quiet setup succeeds, even across
  crashes and restarts, via a durable obligation file. Both the pre-2026.10
  shared device registry and the 2026.10+ split (single-owner) device registry
  are supported. A management device with child devices is reported as a
  blocker. See
  [docs/ha-integration.md](docs/ha-integration.md#legacy_fleet_migration).
- Repair issues: `legacy_migration_available` while legacy entries remain,
  `migration_recovery_failed` if an interrupted migration cannot be settled, and
  `migration_reverted_not_loaded` if restored legacy entries did not start.

### Fixed

- A managed (canary) update journal now resolves its owner on a fleet panel
  whose management ID is its legacy entry ID (kept so entity unique IDs never
  change). It is accepted only when the subentry ID is exactly the one the
  migration derived from that ID. Install handoffs still require the
  fingerprint.

## [0.11.6] - 2026-11-05

This is a Home Assistant integration release only. The bundled on-panel agent
stays at 0.11.3 with release ordinal 5, so panels already on 0.11.3 need no
update and their Update entities stay current. Installing it does not touch
panels or their retained rollback baselines.

### Fixed

- `put_dir()` directory uploads (HA-side SFTP) now use the same 120-second
  idle/stall deadline renewed after each written chunk instead of a fixed
  120-second total. Tests now exercise real shortened deadlines. Follow-up to
  [#238](https://github.com/joyfulhouse/brilliant-mqtt/issues/238), [#240](https://github.com/joyfulhouse/brilliant-mqtt/pull/240),
  [#241](https://github.com/joyfulhouse/brilliant-mqtt/pull/241), and
  [#243](https://github.com/joyfulhouse/brilliant-mqtt/pull/243).

## [0.11.5] - 2026-11-05

This is a Home Assistant integration release only. The bundled on-panel agent
stays at 0.11.3 with release ordinal 5, so panels already on 0.11.3 need no
update and their Update entities stay current. Installing it does not touch
panels or their retained rollback baselines.

### Fixed

- Voice satellite installs no longer time out on slow panels. The SFTP upload
  deadline is now a 120-second idle/stall limit renewed after each written
  chunk instead of a fixed 120-second total. ([#238](https://github.com/joyfulhouse/brilliant-mqtt/issues/238), [#240](https://github.com/joyfulhouse/brilliant-mqtt/pull/240))

## [0.11.4] - 2026-10-26

This is a Home Assistant integration release only. The bundled on-panel agent
stays at 0.11.3 with release ordinal 5, so panels already on 0.11.3 need no
update and their Update entities stay current. Installing it does not touch
panels or their retained rollback baselines.

### Fixed

- Repair no longer upgrades a panel's code or bypasses a retained rollback
  baseline. Automatic repair, the Repair button, the `brilliant_mqtt.repair`
  action (including against the fleet entity), post-OTA refresh, and watchdog
  enablement used to replace installed bridge or watchdog code with a newer
  loaded release without capturing a baseline. That included a panel rolled
  back to its predecessor during a canary rehearsal. These paths now install
  code only where none is installed, and otherwise keep the installed release's
  own code and unit while still restoring configuration and services. Upgrades
  go only through the canaried Update entity or `brilliant_mqtt.redeploy`, so
  loading a new integration release no longer rolls it out to panels that go
  offline. While a panel holds a retained baseline in any state, these paths
  install no code at all and report `baseline_retained_finalize_first` where code
  would be needed. Enabling a watchdog whose installed code differs from the
  bundle reports `release_update_required`. In the stopped pre-ordinal bridge
  recovery, turn the watchdogs back on only after finalizing the baseline.
  ([#220](https://github.com/joyfulhouse/brilliant-mqtt/issues/220))
- Agent updates from the Update entity or `redeploy` retry transient SSH connect
  failures before any panel change. Retried failures are host or network
  unreachable, refused or reset connections, connect timeouts, temporary DNS
  failures and connections lost during connect. A failure is retried only if SSH
  authentication never began, so the password is never sent twice. An update
  makes up to 5 attempts with capped, jittered exponential backoff. The 2-minute
  retry budget starts once the first attempt holds the fleet SSH lock, and later
  lock waits are cut off at that deadline. Progress stays at the pre-connect
  stage while it waits, and each retry logs its attempt number and classified
  reason. Authentication, host-key, key-exchange and admission failures fail
  immediately without retry. When every attempt fails, the update reports the
  attempt count. The fleet SSH lock is released during backoff, and the panel
  stays reserved against a concurrent update or repair. An unload or reload
  during the wait stops the update without connecting or raising a Repair issue.
  Resuming after a connection loss during or after remote mutation remains open
  in #219.
- Panel connect-failure logs record the errno and its symbolic name instead of
  the OS error text, which for a failed TCP connect includes the panel address.
- An interrupted Add Brilliant panel operation that never created a panel entry
  can be settled again (#214). If its recorded address or password no longer
  works, start Add Brilliant panel with the panel's current address and root
  password. After the pinned SSH identity matches, an explicit confirmation rolls
  the panel back to its recorded prior state. The existing verified-restored
  finalization then follows. Recovery uses the candidate recorded in the
  journal, not the currently bundled release. Fresh credentials are never
  written to retained metadata, and failed or unverified recovery is never
  finalized or erased.
- Recovery failures before restore intent now record a typed `last_error`
  (`recovery_connection_failed`, `panel_authentication_failed`,
  `panel_identity_mismatch`, `recovery_artifact_invalid`) shown in diagnostics
  and the repair, instead of an untyped `recovery_failed` with
  `last_error: null`.
- Other panels' updates and canary actions blocked by an unrecovered journal
  report `provisioning_recovery_required`, with guidance, instead of
  `transaction_in_progress`. Operations remain serialized.

## [0.11.3] - 2026-10-23

The on-panel agent and Home Assistant integration both move to 0.11.3. The
bundled bridge and watchdog payload carries release ordinal 5; the separately
versioned voice payload remains at 0.1.1. Qualify this release on a canary panel
before updating the remaining panels.

### Fixed

- The bus watchdog remembers an independently observed live writer releasing its
  phase-marker lease, so stale failed-attempt evidence stays revoked after that
  writer exits. Failed continuing bus-attempt writes retain their lease. This
  reduces the read-only-filesystem residual in #143; entirely unsampled recovery
  and watchdog-restart ambiguity still require a separate delivery contract.
- Watchdog reboot guards reject unsafe state files and preserve their rolling
  reboot limits across clock corrections. Wi-Fi storage refusals log once per
  outage while continuing to retry the storage operation.
- Scene events and results wait for their own state to persist before MQTT
  delivery. Retained-ledger loading has a deadline, and orphan cleanup preserves
  temporary files belonging to other ledgers.
- Panel credential repair accepts a changed address and password together while
  preserving the stored SSH identity. Updates explain when an earlier rollback
  baseline needs explicit finalization, and snapshot probe failures include
  safe retry guidance.
- Onboarding can explicitly finalize a verified restored baseline that has no
  Home Assistant owner, using fresh credentials and the retained SSH identity.
  Interrupted cleanup requires fresh authorization on retry and never persists
  the submitted password in retained rollback metadata.
- Onboarding bounds operation-lock and recovery waits. Payload uploads perform
  local filesystem work outside Home Assistant's event loop and settle an
  in-flight read before cancellation closes the remote stream.
- Legacy watchdogs without a VERSION file can inherit a verified same-panel
  pre-0.11.0 bridge version. Admission audit records distinguish admission from
  verified deployment; stopped legacy recovery covers both watchdog units.

- MQTT connection failures use capped exponential retry delays. Repeated bus
  starts fenced by unresolved cleanup eventually exit for a systemd restart;
  `BUS_FENCED_START_LIMIT` configures the threshold (default three).
- Both watchdogs record a persistent UTC shutdown marker on SIGTERM.
- Ignored transition fields no longer prevent safe partial command merging, and
  discarded folded commands produce a warning without exposing payloads.

### Changed

- BLE mesh peripherals appear as separate Home Assistant devices, with their
  primary and auxiliary entities grouped together. Entity unique IDs and MQTT
  topics remain stable across this change and mesh leader changes.

## [0.11.2] - 2026-10-01

The on-panel agent and Home Assistant integration both move to 0.11.2. The
bundled bridge and watchdog payload carries release ordinal 4; the separately
versioned voice payload remains at 0.1.1. Qualify this release on a canary panel
before updating the remaining panels.

### Fixed

- A bus panel whose reboot guard state cannot be written now refuses to
  self-reboot until an operator fixes the storage, preventing an unrecorded
  reboot from being authorized on every boot ([#209](https://github.com/joyfulhouse/brilliant-mqtt/issues/209)).
- The Wi-Fi watchdog no longer crashes when it cannot record a reboot in its
  guard state file. If the state file was already unreadable (for example, a
  directory at that path), the watchdog logs the failure and still reboots,
  at most once per cooldown. If the state reads fine but cannot be written
  (full disk, read-only filesystem, permission denied), the watchdog logs the
  failure and refuses to reboot, because an unrecorded reboot would be
  authorized again on every boot. A panel in that state will not reboot itself
  to recover Wi-Fi until an operator fixes the storage.
  ([#195](https://github.com/joyfulhouse/brilliant-mqtt/issues/195))
- The manifest uses minimum-version specs for `asyncssh` and `paho-mqtt`, so
  hassfest accepts them and the integration still installs on HA 2026.6.x.
- A partial MQTT setter that supersedes a light or switch write still waiting
  for the device now merges per field, with the later value winning, rather than
  dropping the waiting write's other fields. Writes already issued to the
  device, and commands for other loads, are never merged.
  ([#159](https://github.com/joyfulhouse/brilliant-mqtt/issues/159))
- A stalled retained-ledger write now fails closed after 10 seconds, matching
  the MQTT acknowledgement bound. Before that deadline, state for loads the
  panel already owns is no longer held up by another load's pending write.
  After it, publishes fail closed until the late write settles; the next
  publish then rewrites the ledger from memory before anything reaches the
  broker, so a late write cannot drop an owned topic or race a later write.
  Session shutdown and process exit are delayed by at most the deadline.
  ([#176](https://github.com/joyfulhouse/brilliant-mqtt/issues/176))
- A ledger failure during a wired light or switch state publish now reports
  the `retained_ledger` degraded status on the next session tick instead of
  after the next periodic resync.
  ([#177](https://github.com/joyfulhouse/brilliant-mqtt/issues/177))
- Background auto-repair, the Repair button, and the repair service no longer
  auto-admit a pre-0.11.0 panel's code. Only the Update entity, `redeploy`, and
  provisioning, which run the canary and retain a rollback baseline, perform the
  first pre-ordinal upgrade (#181). A `release_override` cannot waive this, and
  the blocked message now points at a plain update instead of an override.
  Those paths need a baseline, which requires the bridge unit to be `active`. If
  a pre-0.11.0 panel's bridge is stopped or failed, repair no longer brings it
  back (as in 0.11.0; only 0.11.1 did) and update reports `baseline_correlation_unsupported`. Start
  `brilliant-mqtt` on the panel and update. Otherwise turn off the panel's
  watchdog component switches, run `brilliant_mqtt.uninstall`, update, then turn
  the watchdogs back on. Uninstall stops and removes the agent, so the bridge
  stays offline until the update completes. See "Recovering a stopped pre-ordinal bridge" in
  `docs/ha-integration.md`.
- Automatic pre-ordinal admission now logs one INFO line per operation, and a
  failure to write its audit record is reported with an operator-safe detail
  (#182).
- After the scene state file is found corrupt, only the first scene or mode
  record the agent observes is treated as history and suppressed. Previously a
  second record that arrived while the first one was still being written to
  disk was also suppressed, so a real scene execution could go unreported
  (#112).
- The Wi-Fi watchdog no longer treats a corrupt, unreadable or wrong-type
  reboot-guard state file as an empty history. It blocks reboots for one
  cooldown period, logs the lost history once at ERROR, then resumes under the
  normal cooldown and cap. A missing state file still counts as a fresh install
  ([#140](https://github.com/joyfulhouse/brilliant-mqtt/issues/140)). The
  fail-closed window is held in memory, so a watchdog restart re-arms it, and a
  restart loop faster than one cooldown keeps reboots blocked; this is the
  deliberate fail-closed direction.
- The bus watchdog now treats corrupt, unreadable, wrong-type, non-finite, or
  future reboot-guard state as lost history and blocks reboots for one cooldown
  before resuming the normal cooldown and rolling cap
  ([#193](https://github.com/joyfulhouse/brilliant-mqtt/issues/193)).

## [0.11.1] - 2026-09-27

The on-panel agent and Home Assistant integration both move to 0.11.1. The
bundled bridge and watchdog payload carries release ordinal 3; the separately
versioned voice payload remains at 0.1.1. Qualify this release on a canary panel
before updating the remaining panels.

### Fixed

- Panels running a strict pre-0.11.0 release with no ordinal can upgrade to an
  ordinal-bearing release without a manual override. Admission is recorded for
  audit and retains the existing canary rollback baseline.

## [0.11.0] - 2026-09-27

The on-panel agent and Home Assistant integration both move to 0.11.0. The
bundled bridge and watchdog payload carries release ordinal 2; the separately
versioned voice payload remains at 0.1.1. Update through the per-panel bridge
**Update** entity after qualifying the release candidate on a canary panel.

### Added

- Panel response diagnostics distinguish command queue/native-write timing,
  outcomes, ticket revocations, and reconnect degradation from basic online
  status in bounded retained bridge metadata. The operational runbooks cover
  Wi-Fi/broadcast response qualification and a diyHue reflection proposal;
  the project documentation also gains a Built with Omnigent badge and footer.
  ([#152](https://github.com/joyfulhouse/brilliant-mqtt/pull/152),
  [#157](https://github.com/joyfulhouse/brilliant-mqtt/pull/157),
  [#154](https://github.com/joyfulhouse/brilliant-mqtt/pull/154))
- Mesh writes expose pending feedback separately from confirmed physical state;
  cancelled publishes invalidate feedback caches.
  ([#156](https://github.com/joyfulhouse/brilliant-mqtt/pull/156))
- Canary updates retain a verified predecessor baseline through the soak period,
  with explicit single-panel rollback/finalization and recovery after interrupted
  operations. Release identity admission checks selected code digests and ordinal
  before mutation; same-version but different code cannot silently overwrite an
  incumbent, and legacy unknown-ordinal installations require a bound override.
  ([#168](https://github.com/joyfulhouse/brilliant-mqtt/pull/168);
  [#165](https://github.com/joyfulhouse/brilliant-mqtt/issues/165),
  [#166](https://github.com/joyfulhouse/brilliant-mqtt/issues/166))

### Changed

- Interactive writes take priority over maintenance without breaking target
  ordering; newer waiting intents supersede stale ones, while maintenance
  retries back off after failures. Ticket recovery preserves the newest write
  across a route change and contains benign write cancellation.
  ([#158](https://github.com/joyfulhouse/brilliant-mqtt/pull/158),
  [#163](https://github.com/joyfulhouse/brilliant-mqtt/pull/163))

### Fixed

- Compatible partial MQTT setters now merge before dispatch rather than losing
  earlier fields; unsafe commands remain FIFO barriers.
  ([#170](https://github.com/joyfulhouse/brilliant-mqtt/pull/170);
  [#159](https://github.com/joyfulhouse/brilliant-mqtt/issues/159))
- Failed or cancelled per-peripheral command workers no longer strand queued
  commands or stall teardown. Bounded recovery, cooldown, and discard logging
  make lane failures and active-fold fallback observable without exposing
  command contents.
  ([#171](https://github.com/joyfulhouse/brilliant-mqtt/pull/171);
  [#160](https://github.com/joyfulhouse/brilliant-mqtt/issues/160),
  [#161](https://github.com/joyfulhouse/brilliant-mqtt/issues/161))
- Wired light and switch feedback no longer lets a delayed pre-command snapshot
  overwrite the requested state (the ON -> OFF -> ON flicker). Native
  observations are kept separate from a provisional request that expires after
  a fixed 20-second window; contradictions that metadata cannot resolve are
  published as `ambiguous` rather than suppressed, and the device's own state is
  published once the window ends. Mesh behaviour is unchanged. New
  `wired_write_status`, `wired_requested` and `wired_write_deadline` keys
  appear while a write is pending.
  ([#174](https://github.com/joyfulhouse/brilliant-mqtt/pull/174);
  [#172](https://github.com/joyfulhouse/brilliant-mqtt/issues/172))

## [0.10.2] - 2026-09-10

The on-panel agent and Home Assistant integration both move to 0.10.2. The
agent's code is unchanged from 0.10.1; the version bump exists so every panel's
per-panel bridge **Update** entity offers this release and re-runs the deploy
through the hardened path below. The voice payload remains at 0.1.1 and is
unchanged.

This release hardens the HA-side deploy machinery after a live finding during
the 0.10.1 fleet rollout — nothing in the panel agent changed.

Canary: the hardened watchdog deploy (`deploy_bus_watchdog` streaming one
tarball + the relay's carried restart) was exercised against the pilot panel
(Office) before release — bus watchdog marker `0.10.1 → 0.10.2`, watchdog
restarted, bus-phase marker `success`, LWT online.

### Fixed

- Integration: on a panel with a marginal Wi-Fi link (guest-bath, during the
  0.10.1 rollout) the bus watchdog's recursive SFTP `put_dir` stalled past the
  120 s operation timeout while the bridge tarball deployed fine. The relay had
  already swapped the new watchdog tree and stamped its `VERSION` marker when it
  died at the restart step, so every later converge read "already converged"
  and skipped the restart — leaving the previous process running code it had
  never loaded (a manual `systemctl restart` fixed it live). Three fixes:
  `deploy_wifi_watchdog` / `deploy_bus_watchdog` now ship ONE gzipped tarball
  (built off-loop, streamed in a single SFTP write, extracted into staging,
  then swapped) — the same transport the bridge payload already uses, instead
  of asyncssh's one-round-trip-per-file recursive put; `_relay_watchdog`
  retries a failed converge once and carries a restart owed by this call's
  deploy across the retry even when the `VERSION` marker already reads
  converged, and force-restarts once more when both attempts fail while the
  marker says the new code is live; and `shell.put_dir` pre-walks the local
  tree in an executor (HA's event-loop watchdog had logged a blocking `scandir`
  for asyncssh's recursive put during the rollout).

## [0.10.1] - 2026-09-10

The on-panel agent and Home Assistant integration both move to 0.10.1. The
agent's code is unchanged from 0.10.0; the version bump exists so every panel's
per-panel bridge **Update** entity offers this release, and installing it is
what brings the bus-health watchdog on each panel up to the same release as
the bridge (see Fixed). The voice payload remains at 0.1.1 and is unchanged.

Canary: the release's panel recipes (`deploy_payload` + bus-watchdog
inspect/redeploy/restart, exactly what the Update entity now runs) were
executed against the pilot panel (Office, flat legacy layout) before release —
watchdog marker converged `None → 0.10.1`, bridge and watchdog restarted
cleanly, bus-phase marker `success`, LWT online.

### Fixed

- Integration: the per-panel **Update** entity install (and the
  `brilliant_mqtt.redeploy` service) shipped the bridge app only, so a fleet
  updated that way kept the previous release's bus-health watchdog code —
  silently breaking the 0.10.0 "upgrade the bridge and the bus watchdog
  together" contract (the old watchdog reads the new bus-phase marker as
  unknown and fails safe to no reboot). The Wi-Fi and bus watchdogs now carry a
  `VERSION` marker under their `/var/brilliant-mqtt/<name>/` directory, and
  every repair, post-OTA refresh and Update-entity install redeploys and
  restarts a selected watchdog whose marker is missing or differs from the
  bundled release. The Update entity converges the companion components before
  restarting the bridge; a companion failure is logged and never fails the
  bridge update.

## [0.10.0] - 2026-09-08

The on-panel agent and Home Assistant integration both move to 0.10.0. Update
every panel through its per-panel bridge **Update** entity. The voice payload
remains at 0.1.1 and is unchanged.

**Upgrade the bridge and the bus-health watchdog together.** The bridge now
stamps a bus-phase marker (`BUS_PHASE_FILE`, default
`/run/brilliant-mqtt/bus-phase`) that the bus-health watchdog reads before it
may reboot a panel. The marker's on-disk format is a shared, versioned
contract: writer and reader must be upgraded and rolled back as a pair. If a
deploy or rollback leaves only one side updated, delete the marker before
starting either service: `rm -f /run/brilliant-mqtt/bus-phase`. Unknown or
version-skewed records fail safe to no reboot. See
`docs/reference/deployment.md` (bus-watchdog phase-file coupling) and
`docs/CONFIGURATION.md` (Bus-health watchdog → `BUS_PHASE_FILE`).

Canary: pilot panel (Office) ran this exact payload under systemd before
release — bus + broker connect, discovery/telemetry, bus-phase marker
stamped and read by the watchdog, and LWT/restart recovery all verified.

### Fixed

#### On-panel agent

- **Bus session teardown no longer leaks resources or lets stale callbacks
  touch the next session.** The observer and processor are owned before they
  are started and unwound on any startup failure or cancellation (a handshake
  failure used to leave the processor's reconnect work alive, and three
  retries stacked three live peers); teardown is fenced by a session token
  and the shutdown flag, so a callback that outlives shutdown cannot deliver
  the rest of its snapshot or continue reconnect fan-out; observer and
  processor close under one total deadline, with an unresolved close fencing
  the next session's start instead of allocating another peer.
  ([#104](https://github.com/joyfulhouse/brilliant-mqtt/pull/104),
  [#135](https://github.com/joyfulhouse/brilliant-mqtt/pull/135);
  [#88](https://github.com/joyfulhouse/brilliant-mqtt/issues/88),
  [#130](https://github.com/joyfulhouse/brilliant-mqtt/issues/130),
  [#131](https://github.com/joyfulhouse/brilliant-mqtt/issues/131))
- **Quiet panels reconnect promptly after the MQTT reader dies.** An
  unexpected end of the MQTT receive loop is consumed on the next session
  tick and rebuilds the session, instead of going unnoticed until the next
  publish or the periodic resync on a panel whose state was not changing.
  ([#100](https://github.com/joyfulhouse/brilliant-mqtt/pull/100);
  [#89](https://github.com/joyfulhouse/brilliant-mqtt/issues/89))
- **Inbound MQTT backlog is bounded**, so a stalled bus write plus an
  automation burst can no longer grow memory until the 96 MB service cap
  restarts the agent. The transport queue upstream of the per-peripheral
  command lanes is capped at 64 messages / 256 KiB of payload, with
  latest-wins coalescing for idempotent setters at admission. Exceeding a
  bound is an observable overload: the excess is shed and logged and the
  session is rebuilt through the normal backoff, never dropped silently.
  ([#101](https://github.com/joyfulhouse/brilliant-mqtt/pull/101);
  [#90](https://github.com/joyfulhouse/brilliant-mqtt/issues/90))
- **Scene events and command results survive a disconnect between local
  send and broker receipt.** The durable outbox publishes at QoS 1 and marks
  a record delivered only after the broker's PUBACK; an unacknowledged record
  is replayed with the same dedup key / command id, including across a
  restart. Broker acknowledgment is a transport guarantee only, not proof
  that Home Assistant processed the message.
  ([#107](https://github.com/joyfulhouse/brilliant-mqtt/pull/107);
  [#92](https://github.com/joyfulhouse/brilliant-mqtt/issues/92))
- **A second scene or mode command after a delivered result reaches the
  bus.** Outbox pruning could drop an event still referenced by a delivered
  result; the next state snapshot then failed validation, marked the scene
  state untrusted, and routed every later command to health only. Pruning
  now clears the dependency first and persists once per delivery; a state
  file written by the old rule self-heals on load.
  ([#136](https://github.com/joyfulhouse/brilliant-mqtt/pull/136);
  [#124](https://github.com/joyfulhouse/brilliant-mqtt/issues/124),
  [#122](https://github.com/joyfulhouse/brilliant-mqtt/issues/122))
- **Repeated same-mode activations are detected through polling when the
  push is missed.** The hot-poll change fingerprint includes the
  `manual_mode_id` timestamp, so re-activating the current mode with a new
  bus timestamp emits its event and confirms a pending command instead of
  timing out. Scene blobs, whose value already embeds the execution time,
  keep their timestamp-only refreshes suppressed.
  ([#105](https://github.com/joyfulhouse/brilliant-mqtt/pull/105);
  [#93](https://github.com/joyfulhouse/brilliant-mqtt/issues/93))
- **Scene and mode commands are confirmed only by executions at or after the
  request.** Each pending command records a panel-clock baseline; a delayed
  or historical execution newer than the watermark but older than the
  request still emits its native event but no longer returns
  `accepted: true`. Mode `Variable.timestamp` is panel-clock epoch-ms and a
  same-value write does not re-stamp, so a request for the already-active
  mode is settled by the successful write RPC rather than waiting for a
  stamp that never comes.
  ([#116](https://github.com/joyfulhouse/brilliant-mqtt/pull/116),
  [#141](https://github.com/joyfulhouse/brilliant-mqtt/pull/141);
  [#94](https://github.com/joyfulhouse/brilliant-mqtt/issues/94),
  [#119](https://github.com/joyfulhouse/brilliant-mqtt/issues/119))
  **Operator note:** the scene state file gains a `confirm_after_ms` field
  (no version bump; old files load and are migrated on first save). A state
  file written by 0.10.0 and read by an older agent trips `state_untrusted`
  (a fail-safe drop, not corruption) until the agent is upgraded again.
- **The liveness heartbeat is stamped before broker-dependent work.** Startup
  runs a real bus read and heartbeat before the scene bridge's MQTT
  subscriptions, and `reconcile` beats before publishing availability, so a
  broker that rejects a publish or never SUBACKs cannot starve the heartbeat
  and provoke a bus-watchdog reboot of a healthy panel. Scene callbacks are
  registered at construction and early executions buffered, so nothing is
  lost during the startup window.
  ([#118](https://github.com/joyfulhouse/brilliant-mqtt/pull/118),
  [#139](https://github.com/joyfulhouse/brilliant-mqtt/pull/139);
  [#87](https://github.com/joyfulhouse/brilliant-mqtt/issues/87),
  [#125](https://github.com/joyfulhouse/brilliant-mqtt/issues/125))

#### Bus-health watchdog

- **Broker-only outages no longer reboot a healthy panel.** A stale
  heartbeat alone is no longer enough: the watchdog also requires the
  bus-phase marker to attribute the stall to the local bus. Broker refusal,
  DNS/TLS/auth failures, and retained-ledger errors never reach the bus, so
  they read as `pre_bus` and cannot qualify; a sustained bus handshake/read
  failure still reboots under the existing cooldown/cap. A failed stamp
  disables only the reboot guard (logged at WARNING) and never takes the
  bridge down; a marker naming pid <= 1 is rejected. Attribution is timed
  and generation-aware: only an unbroken run of validated bus-attempt
  failures within a 300 s continuity bound counts, a successful read resets
  it, an attempt is not authoritative until its lease is acquired, and
  evidence older than the bridge unit's current systemd start generation is
  discarded. The watchdog needs `systemctl show` on the bridge unit to
  succeed; a failed or empty query degrades to no reboot.
  ([#99](https://github.com/joyfulhouse/brilliant-mqtt/pull/99),
  [#115](https://github.com/joyfulhouse/brilliant-mqtt/pull/115),
  [#139](https://github.com/joyfulhouse/brilliant-mqtt/pull/139);
  [#87](https://github.com/joyfulhouse/brilliant-mqtt/issues/87),
  [#111](https://github.com/joyfulhouse/brilliant-mqtt/issues/111),
  [#126](https://github.com/joyfulhouse/brilliant-mqtt/issues/126),
  [#127](https://github.com/joyfulhouse/brilliant-mqtt/issues/127),
  [#133](https://github.com/joyfulhouse/brilliant-mqtt/issues/133))
  **Operator note:** see the paired-upgrade contract at the top of this
  release. Known residual: on a read-only filesystem a recovered-but-
  unrecorded bus whose writer then dies can be honored as a stale attempt
  for up to ~300 s during restart backoff
  ([#143](https://github.com/joyfulhouse/brilliant-mqtt/issues/143)).
- **Every probe, recovery, and reboot child process is bounded** (`ip
  route`, `ping`, `systemctl is-active`, `systemctl reboot`): on timeout the
  whole process group is killed and reaped, the result reads conservatively,
  and the poll loop continues instead of wedging alive-but-stuck.
  ([#117](https://github.com/joyfulhouse/brilliant-mqtt/pull/117);
  [#97](https://github.com/joyfulhouse/brilliant-mqtt/issues/97))

#### Wi-Fi watchdog

- **A reboot deferred or unconfirmed during an outage is retried.** The
  reboot rung used to latch as fired the moment it was wanted, so a reboot
  blocked by the 1 h cooldown or the rolling cap — or one whose `systemctl
  reboot` timed out or failed after the GPIO/SDIO reset — was never
  requested again until connectivity returned or the daemon restarted. The
  rung now stays re-armable on every guard-eligible poll, every destructive
  attempt is charged to the persisted cooldown/cap (the sole rate limiter),
  and a blocked reboot logs its deferral once rather than looping.
  Soft-reconnect and service-restart rungs remain one-shot.
  ([#106](https://github.com/joyfulhouse/brilliant-mqtt/pull/106),
  [#138](https://github.com/joyfulhouse/brilliant-mqtt/pull/138);
  [#91](https://github.com/joyfulhouse/brilliant-mqtt/issues/91),
  [#128](https://github.com/joyfulhouse/brilliant-mqtt/issues/128))
- **Inconclusive probes cannot drive a destructive recovery.** Route
  discovery and gateway ping are tri-state; a local timeout pauses outage
  evidence instead of counting as a confirmed failure, so a panel whose
  probes merely could not finish is not GPIO-reset or rebooted. The optional
  broker TCP diagnostic resolves DNS in a killed-and-reaped child under one
  total deadline shared with every connect attempt (IPv4 candidates first,
  fair-share slices), reports `INCONCLUSIVE` on any timeout, and stays
  log-only — it never feeds the ladder.
  ([#117](https://github.com/joyfulhouse/brilliant-mqtt/pull/117),
  [#138](https://github.com/joyfulhouse/brilliant-mqtt/pull/138);
  [#97](https://github.com/joyfulhouse/brilliant-mqtt/issues/97),
  [#129](https://github.com/joyfulhouse/brilliant-mqtt/issues/129))

#### Hue CA hook

- **A Hue coordinator reload that failed or was interrupted is retried.**
  The oneshot appends the operator CA and then restarts the coordinator; if
  the restart raised or the run was killed in between, every later run saw
  the CA present and no-op'd, leaving the coordinator on stale TLS trust
  indefinitely. The owed reload is now recorded durably before the restart
  attempt and cleared only on success, so a later timer run retries it. New
  env vars: `HUE_CA_STATE_PATH` (default
  `/var/brilliant-hue-ca/pending-reload.json`) and
  `HUE_CA_MIN_RETRY_INTERVAL_S` (default `300`).
  ([#108](https://github.com/joyfulhouse/brilliant-mqtt/pull/108);
  [#96](https://github.com/joyfulhouse/brilliant-mqtt/issues/96))

#### Home Assistant integration

- **Automatic panel repair and offline escalation are suspended while Home
  Assistant has lost its MQTT broker.** A panel that only looks offline
  because HA cannot see the broker is not repaired over SSH or flagged
  `needs_attention`; a queued auto-repair re-checks shutdown state, panel
  availability, and broker health after acquiring the fleet SSH lock and
  skips itself if the panel recovered meanwhile; the post-repair recovery
  verdict re-checks broker health after the lock wait and after journal
  collection, deferring rather than escalating when HA cannot observe the
  panel. When the broker returns, every still-offline panel is re-judged
  from a fresh grace window. Manual **Repair** is ungated.
  ([#110](https://github.com/joyfulhouse/brilliant-mqtt/pull/110),
  [#134](https://github.com/joyfulhouse/brilliant-mqtt/pull/134);
  [#95](https://github.com/joyfulhouse/brilliant-mqtt/issues/95),
  [#132](https://github.com/joyfulhouse/brilliant-mqtt/issues/132))

### Performance

- **Bus pushes nobody wants cost nothing.** Each bridge hands the bus
  adapter a device-scope predicate, so a mesh standby (and the panel bridge
  seeing the `ble_mesh` device) drops the raw push before any normalization;
  for wanted devices, normalization is deferred to delivery from an
  immutable primitive snapshot, so a superseded coalesced snapshot is
  discarded unnormalized. Operation-count evidence only (no on-panel CPU
  measurement): 100 mesh snapshots on a standby went from 4,000
  normalizations to 0.
  ([#109](https://github.com/joyfulhouse/brilliant-mqtt/pull/109);
  [#98](https://github.com/joyfulhouse/brilliant-mqtt/issues/98))

### Tests

- The local `_Bus` fake in the watchdog session tests accepts the
  `want_device` keyword added by #98, restoring the agent CI job that a
  semantic merge conflict between #109 and #118 had turned red.
  ([#121](https://github.com/joyfulhouse/brilliant-mqtt/pull/121);
  [#120](https://github.com/joyfulhouse/brilliant-mqtt/issues/120))
- The agent test suite now runs on non-Linux developer machines: a
  `tests/conftest.py` stand-in replaces the Linux-only `/proc` boot-id /
  process-generation helpers when `/proc` is absent, and the three
  child-process phase-writer tests are skipped there (CI on Linux still
  exercises the real helpers).

## [0.9.3] - 2026-09-05

The on-panel agent and Home Assistant integration versions move to 0.9.3.
This is an agent-only release; integration code is unchanged. Update every
panel through its per-panel bridge **Update** entity. The voice payload remains
at 0.1.1 and is unchanged.

### Fixed

- **Ring live-view bus stalls no longer trigger eager agent session rebuilds.**
  Periodic resync reads now get one retry 30 seconds after a timeout, and a due
  resync is deferred while a hot-poll stall backoff is active. A first hot-poll
  timeout suppresses further hot polls for 30 seconds while command handling
  and the stale-stream watchdog remain active. A second consecutive read miss
  still rebuilds the session.
  ([#84](https://github.com/joyfulhouse/brilliant-mqtt/pull/84);
  [#83](https://github.com/joyfulhouse/brilliant-mqtt/issues/83))
  **Operator note:** this bounded grace trades faster recovery from Ring-doorbell
  live-view popup bus stalls for slower detection of a genuinely dead bus:
  approximately 40–45 s instead of 12–20 s.

## [0.9.2] - 2026-09-03

The on-panel agent and Home Assistant integration move to 0.9.2. Update every
panel through its per-panel bridge **Update** entity. The voice payload remains
at 0.1.1 and is unchanged.

### Fixed

- **Connect-stage failures now carry actionable diagnostics.** All four
  integration connect-stage handlers log the panel identity and exception
  class; `OSError` includes its errno and strerror, while AsyncSSH failures
  include their class and message. User-facing Repairs summaries and the
  allow-listed panel-operation path are unchanged.
  ([#79](https://github.com/joyfulhouse/brilliant-mqtt/pull/79); #75)
- **MQTT subscription hardening prevents avoidable session rebuilds.** SUBACK
  reason codes are validated, command-topic subscriptions are deduplicated per
  session, and periodic resync gets one retry before two consecutive subscribe
  failures rebuild the session; initial reconcile remains fail-fast. This
  directly targets the multi-minute availability outages observed on weak-Wi-Fi
  Guest Bathroom and Office Bathroom panels after SUBACK-timeout session
  rebuilds.
  ([#78](https://github.com/joyfulhouse/brilliant-mqtt/pull/78); #76)
- **Post-update and repair recovery reports its true origin and tolerates
  reconnect activity.** Timeout reasons now name whether an update or repair
  failed to recover, and append the API-drift diagnosis only when the journal
  contains its signature. A reconnecting panel receives one bounded 90 s
  extension after the existing 60 s window; a silent panel still escalates at
  60 s. Recovery timers use monotonic generations, cannot be orphaned, snapshot
  await-race state consistently, and classify diagnostics against the actual
  recovery origin. This changes the post-update/repair health-escalation reason
  text and caps the extended recovery window at 150 s.
  ([#80](https://github.com/joyfulhouse/brilliant-mqtt/pull/80); #77)

## [0.9.1] - 2026-09-02

The on-panel agent and Home Assistant integration move to 0.9.1. Every panel
needs an agent update through its per-panel bridge **Update** entity. Mesh
writes now serialize per device; after a slow write, Home Assistant shows
`unknown` until observed state confirms or contradicts it. The voice payload
remains at 0.1.1 and is unchanged.

### Changed

- **Bus writes serialize per device and no longer rebuild the session on a
  single timeout.** The on-panel agent now takes one write lock per bus
  device (the panel's own loads, `ble_mesh`), so near-simultaneous commands
  for different mesh peripherals run one after another instead of
  saturating the bus; reads are never queued behind a write. The 5 s write
  deadline starts after the lock is acquired, and reaching it no longer
  cancels the write or rebuilds the session — the write runs on detached and
  its late outcome is logged. Only a write still unresolved after a fixed
  15 s cap triggers the session rebuild. A mesh primary command whose write
  times out is now treated as unresolved: Home Assistant shows `unknown`
  until an observation confirms or contradicts it (the previous snapshot is
  no longer republished as if it were confirmed). Auxiliary values stay
  live. Effect on the 0.9.0 pilot incident: no `offline`/`online` flap and
  no mesh-leader churn from two commands 30 ms apart.
  (#72)

### Fixed

- **MQTT byte payloads no longer create false bridge-health failures.**
  Availability, bridge metadata, HA-control, and scene-control payloads are
  decoded bytes-aware before comparison or JSON parsing. Home Assistant can
  deliver raw bytes when another same-topic subscriber uses `encoding=None`,
  including the MQTT **Listen to a topic** tool; this previously produced
  `"b'online'"` and a false bridge-health problem after `update.install`.
  Undecodable availability now becomes unknown instead of preserving stale
  `online`, and a manual-Repair recheck on a never-seen panel no longer
  escalates. (#70)

## [0.9.0] - 2026-09-02

The on-panel agent moves to 0.9.0 — panels need a redeploy (per-panel bridge
update entity) to pick up the agent-side fixes. The Home Assistant integration
also moves to 0.9.0.

### Changed

- **Observation-confirmed mesh primary writes.** Mesh primary commands no
  longer optimistically report success. Their primary `state` is held at
  `null` for up to 80 seconds while observations settle; a contradictory
  observation cancels the pending command immediately, while a fresh matching
  observation confirms it at the deadline. Auxiliary values remain live, and
  wired-panel and auxiliary writes keep their existing optimistic behavior.
  Home Assistant therefore shows the held `state: null` as `unknown` for up to
  80 seconds after a mesh primary command; automations and conditions
  expecting the commanded state immediately must tolerate `unknown` during
  that window.
  (#66; #46, #47)

### Fixed

- **Native scene execution detection.** The scene bridge now consumes the
  existing shared hot-poll snapshot, so native panel scene executions are
  detected even when execution push callbacks are delayed or absent, without
  adding another bus read. (#61; #39)
- **Legacy reconfigure remains supported in Home Assistant 2026.12.** The
  update listener now owns reload scheduling and legacy reconfigure uses the
  non-reloading completion helper, removing the deprecated listener plus
  reloading-flow pairing. Upgrade the integration before Home Assistant
  2026.12; panels and agents are unaffected. (#62; #59)
- **Panel deploy staging no longer blocks Home Assistant's event loop.** Agent
  payloads are archived off-loop, uploaded as bytes, and extracted through the
  existing fail-closed staging-and-swap path. (#63; #58)
- **Power sensor units.** Brilliant bus readings are deciwatts and are now
  published as watts instead of values 10× too high. Power sensors keep
  `state_class="measurement"`, so existing long-term statistics are not
  migrated automatically; after upgrading, purge or correct affected power
  statistics in **Settings → Developer tools → Statistics**. (#65; #36)
- **armv7 voice payload validation.** Voice payload builds now prefer genuine
  ARM libraries, replace the defective x86-64 TensorFlow Lite library, and
  fail packaging unless every shared object is ELF32 ARM EABI5. The voice
  payload version is now 0.1.1. Panels already holding voice payload 0.1.0 do
  not receive 0.1.1 automatically because agent update and repair deploy voice
  only when the payload is absent. After upgrading, turn the panel's **Voice
  satellite** switch off, then on, to redeploy 0.1.1. (#67; #35)
- **Retained discovery-config cleanup.** On setup, the integration performs a
  bounded, fail-closed garbage-collection pass for illegal pre-ledger retained
  discovery configs owned by managed panels. The first Home Assistant restart
  after upgrading performs the one-time cleanup. (#68; #60)

### Tests

- Home Assistant bus-event tests now use inline callback listeners, removing
  a latent thread-pool timing race under CPU load. (#64; #45)

## [0.8.0] - 2026-08-31

The on-panel agent moves to 0.8.0 — panels need a redeploy (per-panel bridge
update entity) to pick up the agent-side performance work.

### Added

- **Durable per-panel agent cadence settings.** `HOT_POLL_SECONDS` (0–60) and
  `RESYNC_SECONDS` (60–86400) can now be set per panel through the config
  flow's advanced settings (fleet and legacy flows), are validated at every
  ingress, and are rendered into the panel environment on provision, repair,
  and update — so operator tuning survives redeploys. Unset means the agent's
  own defaults apply. (#56)

### Performance

- **Agent hot path:** the main loop reads one shared bus snapshot per tick for
  both bridges; mesh standbys no longer fetch the ~40 `ble_mesh` peripherals
  at all and the mesh leader fetches them exactly once; per-tick state
  projection is computed once and compared before JSON serialization, so an
  unchanged device costs zero serializations. Heartbeat writes are
  rate-limited to one per 10 s. Live-measured: the bridge's CPU share fell
  from ~9.4% to ~1.6% of a core on the pilot panel. (#54)
- **Command latency and burst robustness:** 5 s deadlines on bus RPCs (a write
  timeout latches and rebuilds the session — an outbound-poisoned session is
  invisible to the existing watchdogs); inbound MQTT commands run on
  per-peripheral lanes so a slow write no longer delays unrelated peripherals,
  with latest-wins supersession only for stateful topics (scene/HA-control,
  mesh claims, and buttons stay lossless FIFO); the scene bridge receives
  every push snapshot in order while state bridges coalesce to the newest;
  reconnect reconciles coalesce to one in flight plus one trailing run;
  dispatcher shutdown is double-bounded. (#55)
- **Integration:** the HA-control state listener looks the manifest up by
  entity id (O(1) instead of scanning up to 200 entries on every state event
  in the instance), and availability/problem updates notify listeners once
  per effective change. (#56)

### Fixed

- **First install on systemd 250 panels (firmware v26.07.15.1).** On that
  systemd, `systemctl is-enabled <absent-unit>` prints nothing on stdout, so
  three stdout-parsing probes rejected panels that were merely missing the
  not-yet-installed units: the toolchain probe (`unsupported_panel_toolchain`),
  the layout snapshot (`snapshot_failed`), and `_disabled_state_command` —
  the last reachable on the safety-critical first-install **rollback** path
  (`rollback_failed`) and on optional-component deselection
  (`activation_failed`). All three now treat empty output as `not-found`.
  (#48, #49)
- **Layout snapshot fails closed on an empty `is-active`.** A broken
  `systemctl`/D-Bus that returns empty output for a running service aborts
  the snapshot instead of silently recording the service as inactive —
  protecting the snapshot that rollback later trusts. (#50)
- `RESYNC_SECONDS` must now be > 0 (0 would have forced a full retained
  replay every poll tick), and tampered or out-of-range stored cadence values
  are rejected at load instead of crashing repair/update. (#54, #56)

### CI

- The Quality Scale bronze check follows the config-flow package split
  (`flow/*.py`), un-reddening the workflow. (#51)
- The scene-bridge command-write tests synchronize on the deferred bus write,
  fixing an intermittent CI-only failure. (#52)

## [0.7.1] - 2026-08-02

Integration-only patch release — the on-panel agent stays at 0.7.0 and no
panel redeploy is needed.

### Fixed

- **Scene entities are now created only when Home Assistant control is
  enabled.** The scene select and *Run selected scene* button exist only for
  fleets with the **Enable Home Assistant control** option turned on (the
  option that provisions the panel-side scene bridge). With the option off —
  the default — the integration no longer creates the pair of
  permanently-unavailable entities per panel, and it removes previously
  registered ones from the entity registry on upgrade. Re-enabling the option
  restores the entities with their entity IDs and customizations intact.

### Documentation

- The management-entity table in `docs/ha-integration.md` now reflects the
  conditional scene entities (nine always, two more with Home Assistant
  control enabled).

## [0.7.0] - 2026-08-01

### Added

- **Fleet-first onboarding.** One validated **Brilliant MQTT fleet** config
  entry now owns the broker profile, the shared fleet MQTT credential, and the
  installation-global settings; each panel becomes one Home Assistant config
  subentry sharing a single fleet runtime. Initial setup validates the broker
  end to end — including a real panel-side **setup preflight** driven through
  Home Assistant's own MQTT connection — creates the durably verified empty
  fleet, then chains straight into the same **Add panel** flow used for every
  later panel. Add panel asks only for the panel address and root password;
  MQTT settings, slugs, and mesh priorities are never re-asked.
  - **Verify-before-password SSH identity.** An unauthenticated key exchange
    pins the panel's exact host key *before* the root password is ever sent;
    fleet panels never auto-repin — a changed key requires an explicit,
    deliberate rebind flow.
  - **Staged provisioning with rollback.** Every activation is journaled
    before mutating the panel; staged install → health verification (fresh
    availability, staged-version metadata, initial state, and discovery over
    MQTT — retained replays rejected) → atomic activation. A first-install
    failure leaves no partial unit; an upgrade failure restores the exact
    prior release, environment, unit, and component state.
  - **Stable identity.** Panel MQTT slugs are immutable; the first panel gets
    mesh priority 1 and later panels the next unused value — nothing is ever
    implicitly renumbered. The agent reports an optional
    `BRILLIANT_DEPLOYMENT_ID` in its bridge metadata so the integration can
    correlate deployments.
  - **Focused day-two configuration** per panel (components, overrides, mesh
    priority) and redacted fleet/panel diagnostics. Config entries migrate to
    schema version 4; existing per-panel entries keep loading unchanged and
    are consolidated in a later release.

### Fixed

- **Mesh loads with spaces in their peripheral IDs get entities again.**
  Discovery unique_ids now replace every character Home Assistant rejects in
  a discovery topic (anything outside `[a-zA-Z0-9_-]`) with `_` — previously
  such loads (e.g. `HA Backyard Lamp 1`) produced an illegal discovery topic,
  HA dropped the config, and the load silently had no entity. Already-legal
  unique_ids are byte-identical, so existing entity registrations are
  untouched.
- **Preflight hardening from the v0.6.0 review is now part of the fleet
  branch line:** constant-time pairing-nonce comparison and cancelled-I/O
  settling on every stage that touches the shared MQTT adapter, combined with
  the branch's stricter environment handling (canonical environment-file
  parsing, bounded nonces, exception-safe failure records).

## [0.6.0] - 2026-08-01
### Added

- **Agent payload 0.6.0 — MQTT preflight, retained-topic ownership ledger, and
  TLS support** *(recovered 2026-08-01 from the office panel's live artifact;
  the original branch `feature/mqtt-fleet-onboarding` / commit `2598b09` was
  never pushed — see bd `homelab-8mn7`)*. Three pieces:
  - **Setup preflight** (`preflight.py` + `setup_protocol.py`): a temporary
    panel-side MQTT validation state machine and JSON CLI the HA integration
    can drive during onboarding — staged fleet-auth / bidirectional round-trip
    / discovery-write / retained-replay / cleanup checks over a one-shot,
    redacted-logging MQTT client, reporting a deterministic redacted JSON
    result.
  - **Retained-topic ownership ledger** (`retained_topics.py`): each panel
    durably records (fsync'd atomic JSON under `/var/brilliant-mqtt/state/`)
    every retained topic it owns *before* publishing it, and mirrors the
    manifest to `brilliant/<panel>/ownership` (retained, QoS 1) — making later
    cleanup of a renamed/retired panel's retained topics safe. Fail-closed: a
    broken ledger halts the session (60 s backoff loop) and publishes a
    `degraded: retained_ledger` diagnostic on the panel's bridge topic.
  - **Broker TLS** (`MQTT_TLS_ENABLED` / `MQTT_TLS_CA_FILE`): strict
    server-authenticated TLS context (hostname check + CERT_REQUIRED),
    default off — the LAN-only broker stays plaintext until an operator
    opts in.
  Plus: one hot-poll bus-read timeout now earns a single retry before the
  session rebuilds (`HotPollReadTimeout`); `BRILLIANT_PANEL` is validated as a
  canonical non-reserved slug at startup; the MQTT adapter is one-shot with a
  checked-disconnect mode; `MqttClient.publish` gained a `qos` parameter.
  *(Recovery deltas vs the panel artifact: the panel-slug pattern keeps main's
  63-char bound, and two `object.__new__`-style tests initialize the new
  callback list.)*

- **Panel reboot with pre-reboot diagnostics.** A new `brilliant_mqtt.reboot`
  service and a per-panel **Reboot panel** button capture a diagnostics bundle
  over SSH and *then* reboot the panel. The panels wedge two ways in practice —
  an uptime-decay wedge that ignores relay commands until a reboot, and Wi-Fi
  power-save packet starvation (MQTT keep-alive timeouts → LWT → unavailable
  cycles) — and the panel's journald is **volatile** (a `/run` tmpfs holding
  only the current boot), so a reboot destroys all evidence. The bundle is
  therefore always captured *before* the reboot and persisted to
  `<config>/brilliant_mqtt/diagnostics/<panel>/<UTC-timestamp>.log` (newest 14
  kept per panel); it collects uptime/memory/`/var` usage, the current-boot and
  bridge-unit journals, kernel Wi-Fi/OOM lines, the `wlan0` link + power-save
  state, connman services, and the bridge unit status — each probe failure-
  tolerant so one dead probe never aborts the bundle. The reboot's inevitable
  mid-command SSH disconnect is treated as success. Diagnostics capture is
  best-effort and never blocks the reboot; the service takes
  `collect_diagnostics` (default on) and `journal_lines` (100–2000, default
  400). Intended for a scheduled staggered overnight reboot automation.
- **Brilliant scenes and modes in Home Assistant** *(in pilot)*. An opt-in
  scene/mode bridge (`SCENE_BRIDGE_ENABLED`) runs on each panel agent's
  existing bus and MQTT sessions: it publishes the panel's scene and mode
  catalogs, fires `brilliant_mqtt_scene` / `brilliant_mqtt_mode` HA events on
  native executions, and accepts `brilliant_mqtt.run_scene` /
  `brilliant_mqtt.set_mode` service calls with **confirmed execution** — a
  command succeeds only after a matching execution record is observed, never
  on a bare bus write. Each panel gains a **Scene** select and a **Run
  selected scene** button. The bridge only catalogs and executes *existing*
  scene/mode IDs; it never creates or edits Brilliant configuration. See
  [the scene bridge guide](docs/brilliant-panel/home-assistant-integration.md).
- **HA MQTT control plane v1.** A versioned, HA-owned contract under
  `brilliant/ha-control/v1/...`: a retained manifest of labeled HA entities
  (with areas, Brilliant-room overrides, and capability-derived commands),
  retained per-entity state, and fenced non-retained command/result exchanges
  with idempotency keys and expiry. The scene/mode topics ride the same
  contract. No panel transport consumes the generic entity manifest yet — it
  is groundwork, not a native-tile feature.
- **Legacy HA-mirror cleanup CLI.** `brilliant_mqtt.cleanup_legacy_mirror`
  inventories (dry-run-first) and, on a separate operator decision, deletes
  peripherals persisted by the retired HA-mirror experiments, using strict
  case-sensitive ID and display-name allowlists and fail-closed verification.
  See [HA mirror retirement and cleanup](docs/ha-mirror.md).
- **Virtual Control research toolkit** (`tools/brilliant_vc/`) with
  reference-only systemd units and SHA-256 staged-tree manifests in
  `deploy/`. Research tooling for the blocked native-tile track — fail-closed
  gates, one-shot approval markers, pinned manifests, non-root runtime; not
  installed or started by any repository automation. See
  [the toolkit overview](docs/brilliant-panel/virtual-control-toolkit.md).

### Deprecated

- **The physical-Control HA mirror is retired and must stay inactive.**
  `brilliant-ha-mirror` is hidden from install selection, its installer fails
  closed, and config entries migrate to version 3 with a verified uninstall
  and a redacted Repair when absence cannot be proven. The supported
  replacement is the HA-owned control plane and scene bridge. See
  [HA mirror retirement and cleanup](docs/ha-mirror.md).

### Fixed

- **Agent unit disables panel Wi-Fi power-save at start** — root cause of the
  MQTT keepalive flap / entity churn. The on-panel systemd unit now runs
  `ExecStartPre=-/bin/sh -c 'iw dev wlan0 set power_save off'` before the
  bridge. Wi-Fi power-save drops inbound packets → MQTT keepalive timeouts →
  LWT → ~5-minute unavailable cycles (confirmed live: 20 min with power-save
  off held bridge errors at 0 vs constant before). The `-` prefix keeps it
  strictly best-effort so a missing/failing `iw` can never delay or block the
  bridge, and it rolls out durably across panel reboots via the existing
  redeploy/repair service.

## [0.5.6] - 2026-07-05

### Fixed

- **Bus client-name collision could lock a panel out of its message bus.** The
  bridge registered on the panel's message bus under a fixed name, so a connect
  that timed out mid-handshake could leave a stale "ghost" registration that
  rejected every reconnect with `NameInUseError` — the bridge never recovered
  (all bus-derived entities stuck `unavailable`) until the panel's `message_bus`
  or the panel itself was restarted, and it re-formed on the next timeout. Each
  bridge session now uses a unique client name, so a stale ghost can no longer
  block reconnection and the bridge self-recovers on its normal reconnect.

## [0.5.5] - 2026-07-04

### Added

- **Bus-health watchdog.** A rare failure mode — the panel's internal
  Brilliant message bus wedges mid-handshake, and only a reboot clears it, not
  a bridge restart — now self-recovers instead of needing someone to notice
  and reboot the panel by hand. The bridge now stamps a lightweight heartbeat
  every time it successfully reads the bus, and a new, independent watchdog
  daemon reboots the panel once that heartbeat has gone stale for **30
  minutes** — but only while the bridge is still running and the network is
  up (a plain network outage stays the existing Wi-Fi watchdog's job, so the
  two never fight over the same reboot). Guarded against reboot-looping the
  same way the Wi-Fi watchdog is. Opt in per panel with the new **Bus
  watchdog** switch; see
  [CONFIGURATION.md → Bus-health watchdog](docs/CONFIGURATION.md#bus-health-watchdog).

## [0.5.0] - 2026-07-02

### Changed

- **Mesh-load motion now actually works.** The firmware's motion latch on
  BLE-mesh loads never fires (verified live: scores of 255 with a threshold
  of 45 never tripped it), so the bridge now derives the **Motion** sensor
  from the score stream: motion turns **on** when `motion_score` reaches the
  device's **Motion High Threshold** and turns **off** after a configurable
  hold window (`MOTION_DERIVED_HOLD_S`, default 60 s) with no new spikes.
  Validated against mmwave ground truth (~85% episode recall with ~zero
  false triggers in an 11 h pilot). Enabled by default and inert wherever
  **Motion Score Reporting** is off; set `MOTION_DERIVED_ENABLED=0` to
  restore the raw firmware value. **Motion Low Threshold** no longer affects
  the published sensor (it still writes to the device).

### Fixed

- **Motion threshold range**: the **Motion High/Low Threshold** number
  entities were capped at an assumed 0–100; the real scale is 8-bit
  **0–255** (observed live during calibration).

## [0.4.0] - 2026-07-02

### Added

- **Screen wake-on-motion**: **Wake Screen on Motion** and **Sleep Screen
  After Motion Stops** switches, plus a **Screen Off Timeout** number.
- **Screensaver & lock-screen widgets**: **Screensaver** and **Show Time &
  Date** switches, plus four widget toggles — **Weather Widget**, **Music
  Widget**, **Device Status Widget**, **Solar Savings Widget** (disabled by
  default).
- **Touch-slider & intercom controls**: **Touch Sliders** and **Intercom
  Broadcasts** switches, plus a **Slider Double-Tap Timeout** number (disabled
  by default).
- **Audio & governance switches** (all disabled by default — opt in per
  panel): **Speaker Ducking**, **Low Temperature Mode**, **Firmware
  Auto-Update**, and **Remote Assistance**.
- **Wi-Fi watchdog install switch**: a new **Wi-Fi watchdog** switch on each
  panel's device (parity with the voice satellite switch) installs and
  removes the on-panel Wi-Fi watchdog daemon over SSH.

## [0.3.1] - 2026-07-01

### Added

- **Motion settings now stick.** The panel firmware silently reverts the motion
  *enable* flags (mesh motion scoring; faceplate PIR / screen / light motion
  detection) to defaults within minutes, so turning them on from Home Assistant
  never lasted. The agent now remembers the last value you commanded for the
  motion controls and re-asserts any that drift — batched per device,
  rate-limited bus-wide, durable across panel reboots and firmware updates
  (state lives under `/var`). Enabled by default; see the
  [reconciler settings](docs/CONFIGURATION.md#motion-desired-state-reconciler)
  to tune or disable it. Re-asserted values are echoed to Home Assistant
  immediately, so motion switches no longer blip OFF in history each time the
  firmware fights back.

## [0.3.0] - 2026-06-23

### Added

- **On-panel voice satellite (opt-in, per panel).** A Brilliant panel can now run
  a Home Assistant **ESPHome voice satellite** — on-panel wake word, microphone
  capture, and speaker playback — which Home Assistant discovers automatically
  over zeroconf. Speech-to-text, the conversation agent, and text-to-speech all
  run in your HA Assist pipeline, so the panel stays backend-agnostic. Enable it
  per panel during onboarding (a new **Enable voice satellite** toggle, with a
  **Wake word** choice and an optional Home-Assistant-host override for segmented
  networks), or later with the **Voice satellite** switch and **Wake word** select
  on the panel's device. The integration downloads the voice payload from the
  matching GitHub release asset and installs it over SSH under `/var`
  (OTA-persistent); the Repair flow redeploys it if it goes missing. Acoustic echo
  cancellation is bundled but ships **off** — it is needed only for barge-in, and
  tuning it is a follow-up.

## [0.2.4] - 2026-06-21

### Fixed

- **Agent update now shows progress.** The bridge Update entity never declared
  the `PROGRESS` feature, so Home Assistant ignored its in-progress state and the
  install card showed nothing while the agent deployed. It now renders a
  determinate progress bar through the deploy stages (connect → upload payload →
  write config → restart).

## [0.2.3] - 2026-06-21

### Added

- **Faceplate motion-detection controls (bundled on-panel agent → 0.2.0).** The
  agent now exposes the panel faceplate's motion-detection subsystem as
  **disabled-by-default** entities: switches for **Screen Motion Detection**,
  **PIR Score Reporting**, and **Light Motion Detection**, plus **PIR Motion
  High/Low Threshold** numbers. These let you pick a panel's motion source and
  tune its sensitivity from Home Assistant (enable the ones you need under the
  panel's device). `movement_detected` is driven by whichever detection mode is
  enabled; the PIR thresholds take effect once PIR Score Reporting is on.

## [0.2.2] - 2026-06-21

### Fixed

- **Onboarding now installs the on-panel agent.** Adding a not-yet-installed
  panel previously created the Home Assistant entry but never deployed the
  agent — so the panel published nothing and only the management entities
  appeared, leaving the bridge dark until a separate redeploy. The final
  onboarding step now SSH-installs the agent (push payload → write unit/env →
  enable) before the entry is created; on failure the step stays open with a
  `cannot_install` error and no entry is created.
- **The Repair button now lays down the agent code when it's missing.**
  `inspect_panel` reports whether the agent's runnable code is present, and a
  repair (button or auto-repair) deploys the payload before enabling the unit —
  so it can bootstrap or heal a code-less panel instead of enabling a service
  whose program isn't there. An already-installed panel keeps the light path
  (restore unit/env + enable, no re-upload).

## [0.2.1] - 2026-06-21

### Changed

- **Smarter panel onboarding (HA integration)**: the config flow is now
  **detection-first** — step 1 asks only for the panel **IP + root password**,
  connects once (TOFU host-key pin), and **adopts** an already-installed agent by
  reading its config back (name, broker, mesh priority) with no further questions
  and no changes to the panel. A not-yet-installed panel continues to an **MQTT
  broker** step (pre-filled from the most recent panel) and a **Panel Name** step
  (free-form, slugified for MQTT topics, e.g. "Office Bath" → `office-bath`). The
  **Reconfigure** flow is broadened to edit host / root password / broker / mesh
  priority and **push the change to the panel** (re-render env + restart); the
  panel name stays immutable. Reconfigure refuses to write to a host already
  running a **different** panel's agent (guards a mistyped IP from clobbering
  another controller). The repair path is unchanged — it still always regenerates
  the env from entry data and never reads it back.

## [0.2.0] - 2026-06-21

### Added

- **BLE mesh loads via elected publisher (Milestone 11)**: Brilliant's
  plug-in switches and mesh dimmers (the bus's whole-home virtual `ble_mesh`
  device — 12 controllable loads) are now bridged to HA under a
  publisher-agnostic `brilliant/mesh/...` namespace and one
  "Brilliant BLE Mesh" HA device. Exactly one panel publishes them, elected
  by priority over a retained MQTT claim with heartbeat failover and
  higher-priority preemption (`MESH_PRIORITY`, `MESH_HEARTBEAT_SECONDS`) —
  no duplicate entities across the fleet, no single point of failure, zero
  HA churn when leadership moves. Mesh loads reporting the `-1` power
  sentinel get no junk power sensor. Verified live on the pilot panel:
  12 entities discovered, HA control round-trip ~2 s, leadership re-acquired
  across restarts.

### Fixed

- **Realtime state (power/motion/occupancy)**: live diagnosis found the panel
  lib's notification stream can die *silently* — pushes stop and the
  observer's `get_all()` mirror freezes, so even the periodic resync
  republished stale data. Three-layer fix: a fast scoped `get_device` poll
  (`HOT_POLL_SECONDS`, default 2 s) publishing only payload diffs; a
  processor-reconnect hook that re-subscribes and re-reconciles after gaps;
  and a stale-stream watchdog (`BUS_STALE_SECONDS`, default 900 s) that
  rebuilds the session. Sensor changes now reach HA in ~1–3 s worst-case
  instead of minutes. All state publishes flow through one diff cache, so
  the fast cadence adds no MQTT traffic while values are unchanged.
- Commanded writes now echo state optimistically: the bus does not push
  notifications for some panel variables (e.g. `muted`), so the bridge
  republishes the updated state immediately after a successful write — HA
  reflects aux controls instantly instead of waiting for the 5-min resync.
- Multi-gang aux entities are named per load ("Lights Power",
  "Backyard Lamps Power") instead of colliding into `power` / `power_2`.
- `handle_notification` must be a coroutine: the panel lib's inbound dispatcher
  awaits handler methods, so the previous sync override raised
  `TypeError: object NoneType can't be used in 'await' expression` on every bus
  push (found and fixed during the live pilot).

### Added

- Extended entities (Milestone 10): per-circuit power/temperature/fault
  sensors (incl. always-on gangs), panel controls (mic mute, screen +
  brightness, volumes, night mode, child lock, faceplate LED, identify),
  presence & privacy (panel-in-use occupancy, camera/privacy state, lux
  enable), and Wi-Fi/CPU diagnostics — driven by a declarative
  variable-entity table; HA entity categories + disabled-by-default flags
  keep the fleet tidy; panel firmware surfaces as device `sw_version`.
- Live pilot (2026-06-12): bridge running under systemd; HA
  discovery, telemetry, bidirectional control, and LWT/auto-restart verified
  against the real panel, broker, and Home Assistant.
- Operational logging: reconcile summary, inbound-command trace, bus
  set-variable responses (`LOG_LEVEL=DEBUG` for the full trace).

- **Full bridge implementation (Milestones 3–7):** normalized device model,
  HA entity mapping + MQTT-Discovery payloads, HA-command → bus variable-set
  translation, bridge orchestrator behind `BusClient`/`MqttClient` Protocol
  seams, env-driven config, real `RPCObserver` (deferred panel imports) and
  aiomqtt adapters with LWT, and a supervised entrypoint — comprehensive
  off-panel test suite, `mypy --strict` across src and tests, `py.typed`.
- Milestone-1 live PoC findings (`docs/reference/poc-findings.md`): verified
  connection recipe, real bus schema, device-scoping decision.

- Research: the Brilliant panel local control surface (internal Thrift message
  bus; no off-box API exists).
- Reference docs: introspected message-bus API (`RPCObserver` / ttypes) and the
  on-panel deployment/OTA guide.
- Design spec and task-by-task implementation plan for the message-bus → MQTT
  bridge (operator-internal).
- Project skeleton: uv project, Python 3.10 pin (panel runtime), ruff,
  mypy --strict, pytest.
- Reference systemd unit and manual pilot deploy guide (`deploy/`).
- JoyfulHouse OSS docs standard: LICENSE (MIT), INSTALL.md, CHANGELOG.md,
  FUNDING.yml, CODEOWNERS, and the canonical `docs/` set.

[Unreleased]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.9...HEAD
[0.18.9]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.8...v0.18.9
[0.18.8]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.7...v0.18.8
[0.18.7]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.6...v0.18.7
[0.18.6]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.5...v0.18.6
[0.18.5]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.4...v0.18.5
[0.18.4]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.3...v0.18.4
[0.18.3]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.2...v0.18.3
[0.18.2]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.1...v0.18.2
[0.18.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.17.2...v0.18.0
[0.13.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.13.0...v0.13.1
[0.13.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.12.2...v0.13.0
[0.12.2]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.12.1...v0.12.2
[0.12.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.6...v0.12.0
[0.11.6]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.5...v0.11.6
[0.11.5]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.4...v0.11.5
[0.11.4]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.3...v0.11.4
[0.11.3]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.2...v0.11.3
[0.11.2]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.1...v0.11.2
[0.11.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.9.3...v0.10.0
[0.9.3]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.9.2...v0.9.3
[0.9.2]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.9.1...v0.9.2
[0.9.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.5.6...v0.6.0
[0.5.6]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.5.5...v0.5.6
[0.5.5]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.5.0...v0.5.5
[0.5.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.2.4...v0.3.0
[0.2.4]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.2.3...v0.2.4
[0.2.3]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/joyfulhouse/brilliant-mqtt/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/joyfulhouse/brilliant-mqtt/releases/tag/v0.2.0
