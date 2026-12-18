# Kiosk launcher and independent rescue rehearsal (#239)

**Offline only.** This supplies the packaging boundary and supervision model
for [the kiosk lifecycle](kiosk_lifecycle.md), not a deployable firmware
profile. The only enabled operations in either executable are `qualify` and
`qualify-inventory` on synthetic or sanitized JSON from stdin. `probe`, all mailbox operations,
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
uv run --offline --frozen pytest tests/test_kiosk_office_display.py
uv run --offline --frozen pytest tests/test_kiosk_rescue_proof.py
uv run --offline --frozen pytest tests/test_kiosk_inventory.py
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

## Local read-only inventory

`scripts/brilliant-panel/kiosk_inventory.py` is a standalone, stdlib-only
Python 3.10 source. It produces the local observation that `qualify-inventory`
compares. A trusted operator runs it on the panel with the source on stdin
and no other input.

```sh
/usr/bin/python3.10 -ISB - --local-inventory < scripts/brilliant-panel/kiosk_inventory.py > inventory.json
```

It refuses any other argument list and any interpreter without `-I`, `-S` and
`-B`. There is no installer, root override, environment override, network use
or path argument. It is not bundled in the bridge payload or either sealed
image. Running it changes nothing on the panel. Run it as root so that no
`/proc` or sysfs fact is withheld by permissions. Anything it cannot read is
reported as `permission_denied` rather than guessed.

### What it reads

- `systemctl show` with a fixed property allowlist for `switch_ui_app.service`,
  `message_bus.service`, every `brilliant-*` unit in `deploy/` and both kiosk
  units. Each call gets an empty stdin pipe, a fixed environment and a five
  second timeout inside a thirty second budget. A timeout, non-zero exit or
  missing `systemctl` is recorded as an explicit unknown, never as an absent
  unit. Only `LoadState=not-found` reports absence.
- `/proc/<pid>/status`, `stat`, `comm` and `cgroup` for each unit's main process
  and for itself, plus `mountinfo`, `limits`, `meminfo` and two kernel
  values. It never reads `cmdline`, `environ`, file descriptors, `cpuinfo`,
  `version`, the hostname or the boot identifier.
- Framebuffer geometry and input capability bitmaps from sysfs only. It never
  reads device `name`, `phys`, `uniq`, `id/*` or the framebuffer `name`. It
  never opens, lists or stats anything under `/dev`, and never reads input
  events.
- `lstat` metadata of the fixed recovery directories, cgroup controllers,
  watchdog timeout and state, CPU count and free space of `/var` and `/run`.

Every opened file must first be a regular file that resolves inside `/proc`
or `/sys`. It is then opened read-only with `O_NOFOLLOW` and re-checked
against the same inode. Anything else is reported as `not_regular` without
being opened. Mount sources, ExecStart, Environment and other free-form
properties are not requested. Accepted strings must match narrow patterns and
must not look like a MAC or IPv4 address.

### What the output is

Sanitized JSON with schema `brilliant-kiosk-local-inventory/1` and
`eligible: false`. Its `abi` section has exactly the keys of
`office-abi.example.json`. A value that was not observed is `null`, never a
default. `pixel_format`, `touch_x_max` and `touch_y_max` are always `null`
because sysfs does not expose them. `input_event_bytes` is derived from the
interpreter's long size, not read from a device. The `prerequisites` section
holds fixed booleans such as a single framebuffer, a single direct
multitouch device, stock main process inside the stock unit cgroup, kiosk
units absent and a private `rescue-only` directory. Each is `null` when the
inputs were unknown. The `unknown` map names every unobserved fact with a
fixed reason such as `missing`, `permission_denied`, `malformed`, `timeout`
or `not_regular`. `not_measured` lists facts this tool cannot establish.

Either sealed image consumes the file as data only.

```sh
.venv/bin/python -IS "$scratch/images/kiosk" qualify-inventory < inventory.json
```

`qualify-inventory` rejects unknown, missing or duplicate sections, a changed
schema, a claimed `eligible: true` and anything over 64 KiB. It returns the
mismatched, unknown, unmet and unconfirmed names, never the submitted values.
It always returns `eligible: false`, and `abi_match` stays false while any
field is unknown.

### What it does not prove

A clean report is a snapshot of one boot at one moment. It does not prove the
pixel format, touch axis ranges, device node ownership or that the display
and touchscreen can be held exclusively. It does not prove panel, boot or
firmware identity, that rescue and worker identities are isolated, that stock
can be restored or respawned, or that wired controls keep working offline.
Capability bitmaps are decoded with the interpreter's long size, so a 32-bit
interpreter on a 64-bit kernel would misreport them. The tests use synthetic
trees and the host that runs the suite. They prove parsing, refusal and
read-only file access, not any Brilliant hardware fact. Treat the report as
input to a supervised pilot plan, not as permission to run one. Do not attach
raw reports to public issues.

## Office display rehearsal

`launcher.worker_service(guard, root, runtime, office)` attaches the local
display to the existing supervised mailbox. Only the helper image contains
the Office loop and bounded frame and touch decoders. Rescue does not import
the renderer. The preview CLI is unchanged and is not bundled. No argument,
environment variable, file path, plugin request or ABI fixture can supply
an Office binding to either executable. Tests inject a simulated guard and
test-only reviewed release inventory; production admission remains empty.

The trusted provider checks readiness without acquiring the screen. Only
after durable baseline, independent rescue acknowledgement, stock quiescence
and generation start does `acquire` transfer the consumer's descriptor
references. Each room must exactly match `panel`, `fingerprint`, `path`,
`manifest_sha256`, `generation`, `transaction_id` and `boot_id`. The provider
attests the pinned fingerprint and dashboard path independently of the stream.
Its `exclusive(binding)` must serialize use with revocation and return only
literal true while authorized. `RoomStream.valid()` must do the same validity
check; the optional `start()` unblocks a prepared peer, never reconnects it.

The runnable test profile accepts only a fixed-size anonymous memory file
sealed against growth, shrinkage and seal changes, a read-only synthetic
touch pipe and an already connected private Unix stream. One full BFR1 frame
is written at offset zero before its BIN1 acknowledgement. The other two
pages remain untouched. First draw must complete within three seconds; five
seconds without a complete new frame ends the session. The worker does not pump
while it stages an update, so staging with a committed session is bounded by the
stream and the renderer's four-second acknowledgement window, less one second of
bookkeeping. A refused or timed-out update leaves the healthy session running. Remote touch input
is withheld through probation. The physical upper-left 48 by 48 corner is
reserved: holding it for two seconds requests a local handback even without
host cooperation. Partial writes, revoked leases, renderer loss and malformed
frames fail closed. The worker closes consumer descriptors and releases the
lease before verified stock restoration; it never paints over restored stock.
On worker death, the independent owner must first deny access and verify
complete writer quiescence. Rendering again requires a fresh authorization.

### Operator prerequisites for physical delivery

This is **not** a device adapter. The synthetic profile rejects character
devices. A separately reviewed, operator-approved broker must bind the exact
panel, boot, firmware and authorized display and touchscreen identities. It
must supply only preapproved inherited descriptors through the trusted
service boundary, never paths or arbitrary descriptor numbers from HA.
Validate little-endian BGRA8888, 720 by 1280 visible, 720 by 3840 virtual,
2880-byte stride, zero rotation and offsets, and the visible page for the
whole lease. Require a dedicated, fresh 16-byte ARM32 multitouch feed with
axes 0..719 and 0..1279. Exclude sliders, keys, other input sources and
events from prior owners. Do not allow unrelated descriptor inheritance.

Before any pilot, prove exclusive acquisition, bounded lease revocation,
offline wired controls, writer teardown and stock readiness after a forced
worker loss, local exit, renderer failure and firmware change. Record only
sanitized dimensions, policy facts and timing outcomes, not dashboard pixels,
touches or session data. Keep the independent rescue and operator repair
requirements below. No physical delivery or system service is authorized by
the rehearsal.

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

### Independent stock readback and recovery receipt

The worker's journal checksum detects damage, not substitution. Before the
first handoff, rescue compares the proposed stock image with a fresh snapshot
and a separate `Guard.observe_stock()` readback. The provider must measure the
current panel, boot, firmware, stock image, service properties, UI readiness
and local wired control without consulting the worker's result or requiring
HA or MQTT. The offline Office comparator uses the exact recorded properties
in `office-abi.example.json`; it does not infer safe watchdog behavior from
them. A nonzero restart count is a mismatch, not permission to reset a counter.
Two seconds is the rehearsal's sample window, not a measured hardware bound.

Before acknowledging intent, rescue writes, syncs and rereads a private
`rescue-only/accepted-v1` receipt. It commits to the panel/firmware/boot,
transaction, generation and baseline, with separate digests for same-boot
state and persistent policy. It does not duplicate file contents. A new
release while stock is suppressed must match the saved state and boot.
After a worker failure, rescue checks the journal against this receipt under
the writer lock. A different generation is expected for an interrupted
handback, not for a still-active lease. A successful service command is not
enough: recovery also requires fresh stock readback, stable core identities
and offline wired readiness. A failed check during takeover leaves repair
evidence and does not authorize retry. On idle stock, a changing journal or
temporarily missing readback withholds admission instead of stopping a worker.
This does not create a repair notification. A nonzero `NRestarts` or an
unreviewed firmware transition can withhold admission indefinitely. Investigate
the cause rather than clearing the counter or bypassing the readback.

Keep the receipt through disable and interrupted removal. After a reboot on
the same firmware only persistent policy carries over. New runtime and route
state must match the new boot's independently observed image. A firmware change
requires a separately approved stock-only transition **on the rescue side
too**; its table ships empty. Never replay the previous vendor image. Retire
the receipt only when removal has cleared the baseline and fresh readback
confirms stock. A receipt is not authority to remove data or start a kiosk.

**Provisioning and migration gate:** the private `rescue-only` directory must
already exist under the recovery root, mode 0700, owned by the rescue identity
and inaccessible to the worker. Both inert unit templates require it before
startup. A checksum is not authentication: actual isolation of storage, IPC,
mounts and identities still needs independent validation. Do not upgrade over
an existing active or disabled kiosk that lacks a receipt. First obtain a
verified handback and completed removal using its previously trusted recovery
owner. Missing or corrupt proof is never reconstructed from an active worker
journal. If the former owner cannot verify stock, preserve the journal and
require on-site repair rather than accepting the current files as a baseline.
Do not attempt a stock action from a legacy disabled journal using this new
worker. Stock recovery deliberately does not depend on a renewable lease:
an interruption without a receipt can leave routes fenced and require
on-site repair. The helper must not be started on such an installation.

## Separate follow-up before deployment

The two `.service.in` files are inert review templates, not installation
instructions. They lack an install target and grant no physical device access.
Each carries its independent section 8 reserve from the
[component design](component-plugins.md#8-runtime-limits-and-net-resource-qualification):
rescue `MemoryMax=16M`, `CPUQuota=1%`, `TasksMax=8`; helper `MemoryMax=24M`,
`CPUQuota=2%`, `TasksMax=12`; both `Nice=10`. A template test pins these values.
Rendered limits are not enforcement: the panel's systemd and cgroup support for
them, and whether rescue meets its deadline under maximum plugin load, remain
hardware checks.
One test holds a real exclusive lock in a disposable Python child and checks
transfer after its exit. The tests otherwise simulate time, liveness, denial,
termination, readiness and on-site indication. No system service or real
display is manipulated. In particular,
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
