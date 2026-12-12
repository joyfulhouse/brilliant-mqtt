# HA Kiosk release evidence for #237 and #239

**2026-12-11, offline review only.** No firmware profile qualifies for a
pilot. Keep the registry, screen routes and OTA manager unchanged. The
[stock replacement design](component-plugins.md) governs activation, including
the single installer owner and independent local rescue requirements.

## Reproduce the package check

Use the tarball from the [v1.7.2 release](https://github.com/MikeI-Code/brilliant-ha-kiosk/releases/tag/v1.7.2)
as a local data file. Run from this repository's root.

```sh
uv run --offline --frozen python -m tools.check_kiosk_release brilliant-ha-kiosk-v1.7.2.tar.gz
```

The downloaded bytes matched the GitHub asset digest, the published
`.release.json` and `.tar.gz.sha256`. The inspection pin is 838732 bytes and
SHA-256 `b5798c46ac7892264b6e440293212aa01b4a3df749d9b59c305a2b278fe11f4a`.
The local check reads the same bytes it hashes, ignores sidecars and checks
the exact version, both setup copies and all 77 files listed in
`MANIFEST.sha256` in memory. It never unpacks to disk or runs upstream code.
Agreement between assets from the same publisher establishes consistency only.
An installable release still needs independent catalog and adapter review,
including new checks at staging and activation.

## What v1.7.2 implements

Use [upstream section 0](https://github.com/MikeI-Code/brilliant-ha-kiosk/blob/v1.7.2/docs/INTEGRATION.md)
for the current contract. Section 0.15 distinguishes planned features. The
same document at nightly `285e04b` was byte-identical. The actual published
metadata resolves the contradictory upload statements in section 0.1.

- The bundled `ha-kiosk-setup` supports detached changes and `wait`, status,
  env parsing, verification, rollback and reapply. Disable keeps configuration.
  Uninstall keeps photos and preferences. Purge removes those too.
- The [contributor's live matrix](https://github.com/joyfulhouse/brilliant-mqtt/issues/239#issuecomment-7109373023)
  reports non-admin layout access and root-only files. The bundle uses
  `write_secret` for persistent configuration and temporary copies under
  `umask 077` followed by rename for running files. The operator still owns
  rotation and revocation in HA. No credentials or live APIs were tested here.

## Why activation remains blocked

Line numbers refer to files inside the pinned tarball.

- **Protected bus.** `install-local.sh` lines 24, 53-65 and 113-126 install or
  remove a display drop-in and restart `message_bus`. The drop-in redirects
  brightness, power and framebuffer blanking with `BindPaths`. Require a
  display handoff that leaves the bus intact before wrapping any lifecycle
  operation. Upstream's standalone HA integration can also manage installs.
  Prove exclusive management before any takeover.
- **Recovery.** `ha-kiosk-setup` lines 280-341 check a fresh heartbeat, active
  service and normally HA connectivity. Failure can retry the previous version
  or attempt stock restoration. Enabling `switch_ui_app` unconditionally cannot
  restore arbitrary original states. Require frame progress, offline wired
  control, watchdog safety, interruption recovery, bounded broker-loss
  handback, verified stock readiness and measured resource limits.
- **MQTT.** `ha-kiosk/ha-kiosk-mqtt.py` lines 238-262 and 539-541 narrow
  discovery and polling in kiosk mode. Lines 381-383 still subscribe to
  `+/set` under the base topic. Lines 400-414 route load commands based on
  `has_load()` without a kiosk-mode guard. Keep load, power and motion under
  core control. Require scoped commands, bidirectional screen handoff,
  stale-command rejection and retained discovery cleanup on ownership changes.
- **HA permissions.** Direct token access exceeds the design's scoped HA
  broker grant. TTS and media remain unqualified. Keep admin upload off.
- **OTA.** A simulated loss of `/etc` and successful reapply cannot establish
  persistence through a real firmware change. Require before/after evidence
  for the exact firmware, protected units, recovery hook and stock ownership
  with HA offline. Unknown firmware must leave the kiosk stopped.
