# Kiosk launcher and independent rescue rehearsal (#239)

**Offline only.** This supplies the packaging boundary and supervision model
for [the kiosk lifecycle](kiosk_lifecycle.md), not a deployable firmware
profile. The only enabled operation in either executable is `qualify` on
synthetic or sanitized JSON from stdin. `probe`, all mailbox operations,
`serve` and `watch` refuse before touching any recovery path. There is no
environment override, plugin-selected module, firmware grant or installer.

## Reproduce without a panel

From the repository root with the locked Python 3.10 environment available:

```sh
scratch=$(mktemp -d)
uv run --offline --frozen python -m brilliant_kiosk_recovery.launcher_build "$scratch/images"
for image in kiosk kiosk-rescue; do
  .venv/bin/python -IS "$scratch/images/$image" qualify < deploy/kiosk/office-abi.example.json
done
uv run --offline --frozen pytest tests/test_kiosk_launcher.py tests/test_kiosk_helper.py tests/test_payload_parity.py
```

The builder takes only a new output directory. Fixed source inventories and
timestamps produce reproducible zipapps. Each includes its own recovery logic;
the rescue image has no worker service import dependency. Neither loads code
from the bridge, an uploaded release, the current directory or site packages.
The isolated interpreter invocation in the example is for rehearsal. The
shebangs specify **different**, as yet unprovided persistent runtimes.
The archives are not those runtimes. Bootstrapping and verifying each runtime,
its standard library, the two units and their ownership are separate work.

Compare both SHA-256 values with independently reviewed pins. The builder's
output is not a trust root or signature. `launcher_build.verify` checks a
single private regular image and an externally provided digest. No executable
can authenticate itself after import. A future trusted owner must verify both
images and their runtimes before use and keep them immutable to workers.

## Evidence is not authorization

`qualify` compares an exact bounded record with the expected ARMv7 little-endian
32-bit CPython 3.10 ABI, 16-byte input records, portrait BGRA8888 layout and
touchscreen ranges. These are comparison criteria, not fresh measurements.
It rejects duplicate, missing and extra fields and reports mismatched field
names, never submitted values. The office UI observation is enabled, active,
running, `Type=notify`, `Restart=always`, `KillMode=control-group` and zero
observed restarts. The example normalizes 3 seconds to 3000000 microseconds
and each one-minute start, stop and watchdog timeout to 60000000 microseconds.
An exact match still returns `eligible=false`. It proves neither stable UI
readiness nor safe suppression, respawn behavior or a working rescue path.

## Independent ownership

The internal test seam supplies simulated firmware and a separate guard. Both
the durable recovery root and volatile lease directory must be private. A new
rescue generation chooses a fresh epoch. The worker publishes a five-second
lease bound to that epoch, panel/firmware/boot identity, transaction,
generation and baseline. Rescue re-reads the durable intent and proves stock
restorability before acknowledging a handoff. No acknowledgement means no
stock stop. Only successful worker health observations renew active ownership.
The rescue loop checks every 250 ms; fresh lease records cannot move the
absolute handoff deadline. A missing rescue heartbeat prevents admission but
must not prevent the worker's own stock recovery. While nothing is owned, an
unready stock UI (boot or its own restart) only withdraws admission; it is not
a rescue or repair. A handback after reboot or OTA still names the previous
identity, so rescue matches it by panel and lease binding, not the live boot.

Expiry, worker loss, journal damage or a new rescue generation invalidates
ownership. Rescue denies device access, records a persistent attempt, asks the
independent guard to stop the worker, verifies quiescence, takes the same
exclusive writer lock and verifies quiescence again. Only then may it invoke
the interrupted recovery path. No candidate is activated. An interrupted
cleanup with verified stock and drained runtime remains pending for HA.
An unresolved writer, corrupted evidence or failed handback leaves a local
failure indication and repair marker; no automatic retry, reboot or journal
deletion. Preserve all evidence for the named on-site recovery owner.

## Separate follow-up before deployment

The two `.service.in` files are inert review templates, not installation
instructions. They lack an install target and grant no physical device access.
The tests simulate time, liveness, denial, termination, readiness and on-site
indication; no system service or real display is manipulated. In particular,
Python timers cannot qualify a stalled kernel call or a hung rescue process.
The examples do not establish systemd feature support on any firmware.

Production needs independent measured runtimes and immutable pins, protected
storage and authenticated IPC boundaries, a qualified boot/watchdog trigger,
whole-cgroup stop and device revocation proof, and a surviving local repair
indicator. Also require authentic stock inventory, exact restore, preserved
operator denies, qualified OTA and core PID continuity, offline wired control,
bounded cleanup and resource evidence. Test loss of each runtime, simultaneous
failure, OOM and hanging processes under separately authorized conditions.
Until then keep both firmware and rollout allowlists empty.
