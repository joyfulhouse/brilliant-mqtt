# Release qualification after rollout

This runbook records the live qualification still owed for a release that is
already published and installed, and the procedure for completing it. It
complements the [deployment procedure](deployment.md),
[validation evidence levels](../brilliant-panel/validation-runbook.md#evidence-levels)
and [retained rollback procedure](../canary-rollback.md).

A software-health soak, a reported Home Assistant state change and a physically
observed light response are different measurements. Record each separately. A
bus acknowledgement or a retained MQTT `online` message does not establish
physical actuation or native panel-slider responsiveness.

## Production qualification on 2026-12-12 UTC

**Controlled rollout completed with rollback retained.** The 0.14.0
prerelease at `923338d3239c60062f0b8869625f11354c0f8a3b` (#308) passed
all nine checks. All 162 HACS files matched the tested tree. The integration
and bridge were 0.14.0, agent ordinal 9. The public stable channel remained
at 0.12.3 during this window.

| Legacy fixed-layout pilot | Evidence |
| --- | --- |
| Install | 155.1 s with fresh health. Bridge digest matched the release. The selected bus watchdog was byte-identical and kept its proven 0.12.0 ordinal 7 identity because unchanged code is skipped. |
| Rollback | 95.1 s within the 300 s limit. The journal cleared, the baseline was restored with a fresh recovery deployment ID and both component identities including layouts matched the original collection exactly. |
| Return to candidate | Finalizing the restored baseline took 4.9 s. Reinstall took 144.6 s, reproduced the first candidate identities and captured a new baseline. Mesh leadership returned after restart. |
| Resources and soak | Bridge cgroup memory was 21,352,448 bytes before install, 21,532,672 after and 20,905,984 at the final check. The pilot retained the same process through fleet deployment with verified code and zero automatic restarts. |

Subsequent individual updates took 134.7–230.4 s. At 08:44 UTC the running
integration and all 15 agents reported 0.14.0. All agents were healthy with
zero active journals, zero pending updates and 15 rollback baselines in
`soak`. This rehearsal covered the fixed layout only. Conversion to a release
link and rollback from that conversion still need live qualification.

### Response measurements

Both designated loads started and ended off. The second window required each
step within 3 s, the final burst value within 5 s and no reversion within 10 s.

| Observation path | Result |
| --- | --- |
| Wired Home Assistant primary | Steps took 0.36, 0.20 and 0.53 s. The burst settled in 0.38 s. |
| Mesh Home Assistant primary via Brilliant | **Failed the 3 s display threshold.** The first trace showed OFF after the full hold. In the second window Brilliant confirmed OFF at 80.84 s. |
| Independent HomeKit entity for the same mesh load, commands via Brilliant | Steps took 0.32, 0.93 and 1.11 s. The ten-write burst settled in 0.80 s and held. OFF appeared in 0.50 s. |

The [mesh confirmation policy](mesh-write-feedback.md) holds the primary
unknown for **80 seconds** after acceptance because the native mirror can
revert as late as 75.2 s. Even an immediate match must still have fresh
support at expiry. The independent readings met their thresholds. Physical
illumination and touch latency remain unmeasured.

Keep #164 open for the missed primary threshold, outstanding response
coverage (including partial commands), soak sign-off and baseline finalization.
Keep #225 and #173 open for intermittent native forwarding and network
recurrence. A healthy fleet snapshot cannot rule out either fault.

## Historical qualification: 0.11.3 agent, 0.11.4 integration

[`v0.11.3`](https://github.com/joyfulhouse/brilliant-mqtt/releases/tag/v0.11.3)
(release ordinal 5, voice payload 0.1.1) was the agent release installed on
every panel during the 2026-10-26 qualification window. Its contents are in
the [changelog](../../CHANGELOG.md).
[`v0.11.4`](https://github.com/joyfulhouse/brilliant-mqtt/releases/tag/v0.11.4)
is a Home Assistant integration release only: it bundles the same 0.11.3 agent
payload with release ordinal 5, so it neither changes nor updates panels.
Earlier versions of this runbook targeted 0.11.2 and listed gates to satisfy
before publication. Publication and rollout have already happened, so those
gates now record what was met rather than control a decision:

| Gate | Status for 0.11.3 |
| --- | --- |
| Final code and review | Met: reviewed combined commit, both runtime gates and hosted CI |
| Distinct release identity | Met: version 0.11.3 with ordinal 5, admitted normally over ordinal 4 |
| Installed parity | Met: the published HACS zip and the loaded integration matched the reviewed manifests; pilot component digests matched |
| Final-candidate soak | Met: more than one day on one pilot with matching digests, unchanged service processes and no automatic restarts |
| Rollback rehearsal | Met: live on the designated pilot on 2026-10-26, from the legacy fixed layout. `canary_rollback` took 105 s (limit 300 s) and restored the predecessor's component digests exactly; the panel then returned to 0.11.3 through finalize and the supported update |
| Responsiveness | **Outstanding**: the 2026-10-26 run on a mesh load is recorded as **FAIL / confounded**, because native peer forwarding was failing (`NoConnectionError`) during it. Repeat it on the mesh load and on a like-for-like panel-local load once the peers are restored |
| Fleet completion | Met: every panel reports 0.11.3 and fresh health; one update needed retries after connection failures (#219) |
| Baseline finalization | **Outstanding**: every panel still retains its predecessor baseline |

The fleet was updated before the rollback and responsiveness rows were complete.
The remaining work therefore qualifies an installed release. If it fails, the
response is a targeted rollback of the affected panels and a fix in a new
release, not a decision about whether to deploy.

Later releases do not inherit this live qualification automatically. Confirm
the actual installed integration and panel identities for every new window.

## Verify installed identity

Before and after each qualification window, confirm that the panel under test
still runs the release. For the Home Assistant integration, run the
[exact-bundle parity gate](deployment.md#office-exact-bundle-parity-gate)
against the loaded integration. On a release-link panel layout, also run its
`panel-release` leg. That command requires `current` to select one direct child
of `releases`; its failure on a legacy layout must not be suppressed or relabeled
as a pass. Panels on the [legacy fixed layout](#legacy-fixed-layout) use the
[component identity comparison](#comparing-component-identities) instead.

### Legacy fixed layout

A panel on the legacy fixed layout keeps its code in `/var/brilliant-mqtt/app`,
`vendor`, `wifi_watchdog` and `bus_watchdog`, with no `current` link. Manual
installs and panels updated through the supported single-panel update are in
this state. Two integration paths can upgrade such a panel, and they are
qualified differently.

**(a) Update entity and `brilliant_mqtt.redeploy`: qualified.** The supported
single-panel update and the redeploy action keep the fixed layout. Before they
change code they capture a journaled predecessor baseline under
`/var/brilliant-mqtt/.rollback/<id>/`, which `brilliant_mqtt.canary_rollback`
restores (see the [rollback runbook](../canary-rollback.md)). This is the path
the 2026-10-26 rollback rehearsal exercised.

**(b) Onboarding conversion: off-panel rehearsal only.** Adding a panel through
onboarding runs `PanelProvisioner.async_install`, the journaled conversion from
the fixed layout to `current`/`releases`. The flow reaches it from `_async_provision`
in `custom_components/brilliant_mqtt/flow/onboarding.py`. It runs only if
all of the following hold:

- The panel is not already configured. Onboarding looks up the panel's SSH
  identity with `_duplicate_panel` in `_async_accept_panel_connection` and
  aborts with `already_configured`. `PanelProvisioner.async_install` repeats
  the check as `duplicate_panel`.
- The installed code differs from the bundle. Otherwise release admission is a
  no-op for code and ordinal and the install stops with `release_unchanged`,
  which `async_step_panel_confirm` shows as an abort.
- Every selected component changes. Otherwise it stops with
  `release_selection_conflict` in `PanelProvisioner.async_install`.

When it runs, it snapshots the panel and journals the operation as `UPGRADE`
for any snapshot that is not `ABSENT`, stages the release with `stage_release`,
and activation repoints `current` at the staged release (`activate_staged`
and `_activation_commit_command` in `panel_ops.py`). Rolling
back a converted legacy panel restores the saved fixed-layout files and removes
`current` (`rollback_snapshot` in `panel_ops.py`).

Run the isolated filesystem rehearsal from the repository root:

```sh
uv run --project ha --frozen pytest -c ha/pyproject.toml \
  ha/tests/test_canary_rollback.py -k legacy_onboarding_conversion_and_rollback
```

The two cases start with synthetic legacy bridge and watchdog code, use
the bundled payload and generated environment, and run the production
provisioner, disk-backed journal and panel recipes on a temporary tree. They
check the inactive stage, the actual `current` symlink, selected unit files,
service states and component digests and ordinals. The candidate selects the
bridge and bus watchdog, leaving out the previously active Wi-Fi watchdog.
The tests damage inactive legacy files so that removing the link alone cannot
pass as restoration.

- **Named rollback:** commit the simulated config handoff, reload the retained
  `soak` record and roll back that transaction.
- **Failed onboarding (#226):** simulate a health failure after activation,
  verify automatic rollback, then check that another add remains blocked until
  explicit ownerless finalization. A fresh add must reach a new `soak` record.

Both paths verify the restored component identities, service units and states,
version, CA and environment. After exact restoration `restart_restored` changes
only the live environment's deployment ID for the recovery health check. The
staged environment remains the captured copy. This is not an OTA test: HA
repair renders broker settings and `ensure_configs` writes both copies.
Both paths check that the candidate is gone and the journal is clear.
SSH, inspection, systemd, broker checks, health reports and HA ownership
are simulated. The recipes use the HA test interpreter and host `mv`, not
panel Python or firmware tools, and do not verify root ownership. This does
not diagnose the reporter's failure or qualify conversion on a panel (#164).
Use path (a) for qualified upgrades of legacy panels.

Never hand-create a `current` link to make a legacy panel pass the
`panel-release` leg. A link the integration did not stage is not a release,
and it changes which code the services run.

### Which checkout to use

Run the integration and payload parity legs from a checkout of the exact
release loaded by Home Assistant, because they must match it byte for byte.
Select the release for the new qualification window; the historical v0.11.4
example does not prescribe a downgrade. If that release predates the
`payload-identities` and `component-identities` modes of
`scripts/brilliant-panel/bundle_manifest.py`, run the helper from a checkout
that contains them and point `payload-identities` at the selected release's
payload. An identity covers only the core code trees, `VERSION` and
`RELEASE_ORDINAL`, none of which a newer helper changes. The installed-selection
proof also pins the six unit templates shipped with the helper's release. A
different release's templates can therefore produce an unproven selection;
use a reviewed helper whose template policy matches the release being qualified.

### Comparing component identities

Set `components` to the panel's actual core selection (Wi-Fi watchdog only
where it is installed); do not omit a failing component to obtain a passing
comparison. The example checks all three core services. The SSH alias must
already have a verified host-key pin, as in the deployment reference.

```bash
set -euo pipefail
legacy_evidence=artifacts/canary/legacy-parity
manifest_helper=scripts/brilliant-panel/bundle_manifest.py
# Checkout of the exact release loaded by HA and selected for this window.
release_payload=../brilliant-mqtt-qualified/custom_components/brilliant_mqtt/agent_payload
components="--component bridge --component wifi_watchdog --component bus_watchdog"
mkdir -p "$legacy_evidence"

uv run python "$manifest_helper" payload-identities "$release_payload" $components \
  > "$legacy_evidence/expected.tsv"

ssh -o NumberOfPasswordPrompts=1 office-qualified \
  "/data/switch-embedded/env/bin/python3 -B -I - component-identities /var/brilliant-mqtt $components" \
  < "$manifest_helper" \
  > "$legacy_evidence/installed.tsv" \
  2> "$legacy_evidence/installed.stderr"

cut -f1-4 "$legacy_evidence/installed.tsv" > "$legacy_evidence/installed-identity.tsv"
diff -u "$legacy_evidence/expected.tsv" "$legacy_evidence/installed-identity.tsv" \
  > "$legacy_evidence/identity.diff" || {
    echo "STOP: installed component identity differs" >&2
    exit 1
  }
```

`payload-identities` prints the component, version, ordinal and digest for each
selected component, separated by tabs. It fails if the payload has no
`RELEASE_ORDINAL` or lacks a selected component. `component-identities` prints
the same four fields followed by the layout (`legacy_fixed` or
`release_link`), or the component followed by `missing`, in the order of the
`--component` arguments. An unproven selection instead prints exactly two
fields, `<component>\tunknown`, with one sanitized reason on stderr. Collection
still exits successfully, but this row has no version, ordinal, digest or layout
and cannot equal a candidate's four-field identity. `cut -f1-4` drops the layout
from proven rows so the two files compare directly; keep `installed.tsv` and
`installed.stderr` as evidence. An unknown row stops qualification at the diff.

Installed selection is proven only for a regular installed unit matching one
of the six stock templates embedded in the helper. The comparison ignores
blank lines, whole-line comments and padding around directives; directive order
and values must match. It accepts the stock `EnvironmentFile` and `PYTHONPATH`
directives only as part of that complete template. A different `ExecStart`,
extra directive, alias or symlink, or missing installed base unit is unproven.
Staged units alone never prove which unit systemd uses.

Any applicable `.conf` drop-in makes selection unproven, including unit-specific,
dash-prefix and type-wide overrides. The fixed search list covers `/etc`, `/run`,
`/usr/local/lib`, `/usr/lib` and `/lib` systemd roots, plus control, transient,
attached and early/normal/late generator directories. An additional base unit
in another search directory is also unproven. The helper refuses these cases
instead of attempting to reproduce systemd's effective configuration.

The stock environment file must be readable, regular and contain only the
single-line assignments accepted by `_STOCK_ENVIRONMENT_NAMES` in the reviewed
helper. This frozen policy matches `panel_ops.render_env`, including `LOG_LEVEL`;
template and environment-policy parity are tested against the shipped sources.
`PYTHONPATH`, `PYTHONHOME`, loader settings, unlisted custom agent settings,
duplicate names and unsupported quoting or continuations make selection
unproven. Environment values are never included in the reason. Even an optional
stock environment-file reference must be readable for this proof.

For an offline image, `--unit-root` must end in `/etc/systemd/system`. All search
paths and the default environment path are rooted in that image; `--env` can
explicitly map its stock environment file to another fixture path. The helper
does not use the real host's environment file for an image scan.

### Read-only collection and manual installs

`component-identities` is strictly read-only. It consults the panel's existing
private identity records but never creates or updates them and never creates a
directory, so it is safe to run over SSH on a production panel. It prints an
ordinal only when selection is proven and an existing record proves it for
exactly the installed code; otherwise it prints `unknown`, which never equals
a candidate ordinal. The
remote command uses `-B -I` so the panel interpreter writes no bytecode and
ignores environment variables, the user site directory and the current
directory; the helper still runs from standard input with its arguments.

The conservative selection policy is CLI-only. It does not change the
integration's persisting `installed_identities` admission behavior.

The integration publishes an ordinal only after an install that changes code:
it hashes the newly selected bytes and then records the candidate's ordinal.
When the installed digest already equals the candidate, release admission is a
no-op for code and ordinal, so the Update entity and `brilliant_mqtt.redeploy`
return without changing code or ordinal and onboarding aborts with
`release_unchanged`. Admission uses the persisting `installed_identities`
scan and may still create or refresh a private identity record with an unknown
ordinal. Only the identity CLI collection is strictly read-only. A legacy or
manual install whose code already equals the current release therefore stays
`unknown` until the next supported update that changes its code. Rerunning
update or redeploy does not prove or assign its release ordinal.

In that case the `diff` above stops on the ordinal column alone. Record the
result as **code matches, ordinal unproven**, not as a pass, and keep the
version and digest columns as the evidence. Do not edit identity records by
hand to make the ordinals match.

An unchanged component can also retain a **proven predecessor identity**,
as the bus watchdog did in the 0.14.0 pilot. Preserve the failed candidate
diff. Verify that the installed digest matches the candidate, the full row
including layout matches the pre-update collection and the installer skipped
identical code. Record that row separately as unchanged with its proven
version and ordinal. Do not claim exact candidate identity for it. Stop on
an unexplained difference or missing proof.

Repeat collection and comparison at the end of each qualification window. If
the comparison fails, stop qualification and investigate the guarded
deployment instead of editing the identity record. These component digests
cover code, not the complete installed unit or mutable configuration: retain
the provisioner's verified unit and configuration evidence, and check each
component's installed unit, version, resource limits and running process
separately. A match for only `bus.py`, `mqttio.py` or `VERSION` does not
substitute for complete component parity. Successful TSV output from both modes
contains no file contents, environment values, credentials, deployment ID or
paths. Errors on stderr can include logical relative filenames; review stderr
before sharing it.

## Rollback rehearsal

Rehearse on one designated panel, using the [rollback runbook](../canary-rollback.md)
for exact service targeting, deadlines, restart recovery and finalization. The
rehearsal temporarily returns that panel to its predecessor release.

1. Confirm the panel's current identity as above, and record its retained
   baseline name and `soak` state from diagnostics in private evidence.
2. Expect repair to leave the rolled-back code alone. While the panel has a
   retained baseline in any state, automatic repair, the **Repair** button, the
   `brilliant_mqtt.repair` action (including against the fleet entity, which
   selects every panel), post-OTA refresh and watchdog enablement never install
   or replace its bridge or watchdog code. They may still restore the installed
   release's units, configuration and services, and a manual repair may restart the
   running bridge of an `offline` panel. Where code would be needed they
   refuse with `baseline_retained_finalize_first`. Repair never upgrades installed
   code without a baseline either. Automatic repair can still restart services
   during the rehearsal, so turning it off on that panel until step 6 keeps
   timing and health evidence attributable to the rollback. Record whether you
   did.
3. Run the single-target `brilliant_mqtt.canary_rollback` action with the
   recorded name. Allow up to 300 seconds overall, including the 90-second
   MQTT verification window. Record the measured duration.
4. Confirm diagnostics show `restored` with a new `recovery_deployment_id`.
   Then confirm the panel's component identities match its predecessor
   (version, ordinal and digests) and that its services are running with fresh
   health. A retained `online` message does not count.
5. Any retained baseline for a panel blocks its next update, including a
   `restored` one. To return the panel to the current release, explicitly run
   `brilliant_mqtt.canary_finalize` for the restored baseline. Then update the
   panel again through the supported single-panel update, which captures a new
   predecessor baseline.
6. Verify the panel's identity matches the current release again, then restore
   its automatic-repair setting if you changed it.

The disposable filesystem and loopback-broker tests in `ha/tests` exercise the
same recipes, including interrupted mutation and restart recovery. They do not
replace this live rehearsal.

## Responsiveness qualification

Use only designated, authorized test loads, record their starting state, and
restore that state after testing. Follow the
[write/restore protocol](../brilliant-panel/validation-runbook.md#5-scalar-writerestore-protocol).
Set the acceptable response-time and reliability thresholds before testing;
report measured results even when they miss those thresholds.

Collect a bounded, timestamped trace for:

1. Sequential ON/OFF and brightness commands, including brightness zero.
2. A rapid slider-like burst with the final requested value recorded. Verify the
   final observed state, intermediate contradictions and time from the last
   request to that state. Do not count API acceptance as completion.
3. Partial and overlapping state/brightness payloads. Check OFF ordering and unsupported/non-idempotent barriers using deterministic
   tests; do not issue unsupported commands to a live load as a probe.
4. Another independent target making progress while one target is busy. Use
   synthetic tests for lane death and cancellation; do not kill production
   workers to reproduce #160.
5. Physical/native-slider response when direct observation is available. Without
   that evidence, mark physical latency unmeasured rather than inferred from HA.

Compare like-for-like before/after traces where available. Distinguish panel-local
loads from mesh loads and identify whether the state came from bridge feedback
or a separate physical observation. Record polling resolution, requested values,
final-state accuracy, queue wait, native RPC time, timeout/cancellation counters,
and session-rebuild deltas from the same running process. Counter resets or
stale retained snapshots invalidate simple subtraction.

For mesh loads, record the [Write status diagnostic](mesh-write-feedback.md#home-assistant-diagnostic),
its deadline, the first independent observation and the primary display time
separately. Follow the trace through the full 80 s window, including a fresh
window after late acceptance. Score the original display threshold even when
the hold explains a miss. A separate observer cannot satisfy that threshold.
If native forwarding errors recur, privately correlate the affected owners
with peer service health, uptime, discovery and the network path to the
leader. Mark the affected trace confounded and repeat the paired wired and
mesh measurements once peer health is established. MQTT leader election
alone cannot restore native forwarding.

#157 exposes bounded timing and rebuild diagnostics. #161 improves evidence when
folding fails or pending folds are discarded. Neither proves physical actuation.
Zero systemd restarts does not mean zero MQTT sessions or native-bus failures.
A mean native RPC duration across maintenance and interactive writes is not an
isolated slider-latency measurement.

### Compare recorded display traces offline

For #164, keep one private JSON record per **paired** wired and mesh case.
Do not reconstruct samples from the historical summaries above. With the
project environment installed, run from the repository root:

```sh
uv run --offline --frozen python tools/check_responsiveness.py < "$paired_trace"
```

The [checker](../../tools/check_responsiveness.py) reads stdin only. Exit 2
means invalid input; exit 0 means a report was produced, **not** a pass.
See the [synthetic fixtures](../../tests/test_check_responsiveness.py) for
the exact shape. Use these keys only:

| Field | Evidence |
| --- | --- |
| `kind`, `limit_ms` | `step`: one ON, ON with brightness (including zero), or OFF, 3000 ms. `burst`: ten ON with brightness requests, 5000 ms. `partial`: brightness alone then ON alone, with a limit declared before the run. |
| `max_gap_ms` | Predeclared maximum spacing between observed samples, no greater than the limit and shorter than 10 s. Record actual resolution and clock uncertainty separately. |
| `network`, `peers` | Each `clear`, `fault` or `unknown` for the measured interval, backed by separate evidence. Not an assessment of long-term recovery. |
| `wired` | Object with `requests` and `primary` arrays. |
| `mesh` | Same keys plus `independent` (separate entity samples or `null`) and `accepted_ms` (final native acceptance on the mesh trace clock, including late acceptance, or `null` if unavailable). Never substitute an API response or an estimated timestamp. |

Each array contains strictly ordered `[ms, state, brightness]` rows. Use
nonnegative integer offsets from one monotonic origin per load, `"ON"`,
`"OFF"` or `null` (absent/unknown), and integer HA brightness 0–255 or
`null`. Keep unknown states even when brightness is present. Use only fresh,
comparable entity samples; never fill gaps with retained or interpolated data.
Start with a known state different from the target before the first request.
Every sample before the final request must have known power. For an ON target
with brightness, each earlier ON sample also needs a known, different
brightness. Missing brightness cannot establish a change.
The checker rejects a target already observed before the last request or
an observation tied with it. Preserve rejected cases as inconclusive.

Match the ordered payloads on both paths. Check the actual request spans,
cadence, starting conditions and observer scaling before comparing results.
`first_match_ms` is measured from the **last request**, not acceptance. A
partial match must retain the earlier brightness. Read `within_limit` and
`stable_10s` separately: a late match still misses, and a mismatch or unknown
within 10 s loses observed stability. A missing match after the limit is a
miss; `null` flags insufficient evidence. `mesh_hold_covered` checks only
that sampling extended 80 s beyond acceptance, not that the write succeeded.
Keep the actual status/deadline history and any re-arm with the original trace.
Report misses even if `confounded` is true; unknown health leaves attribution
inconclusive. No row proves actuation, restoration or release readiness.

### Correlate existing native peer records (#225)

Optionally add a top-level `peer_window` to that same JSON. Use only
already-recorded evidence from one continuous mesh leadership and native bus
session, with a verified mapping from the load to its owning peer. The MQTT
leader and `ble_mesh` pseudo-device are not that mapping. Without it, or if
ownership changed, leave `peers` unknown unless independently faulted. Never
join across a restart. Keep logs, addresses and the alias key private.

Synthetic shape (not an incident record):

```json
{
  "owner": 1, "session": 2, "uncertainty_ms": 10, "coverage_ms": [0, 98000],
  "events": [
    [1000, 2, 1, "connected", 7],
    [1130, 2, 1, "disconnected", 7],
    [1200, 2, 1, "forward_failed", null]
  ]
}
```

- Align the leader journal to the mesh trace clock. Give the worst-case
  alignment error in ms and the uninterrupted log bounds `[start, end]`;
  use `null` bounds for gaps/drops. Without bounded clock error, do not
  correlate. Number owner, session and connection aliases sequentially from
  1 within the record (maximum 65535); never use addresses, ports or PIDs.
  Use bounds and rows from the selected session only. An event from another
  session invalidates the record even outside the trace: the event time is
  not the restart time. Include pre-request link history. If session bounds
  are unproven, do not claim uninterrupted coverage.
- Include up to 4096 ordered rows `[ms, session, owner, kind, connection]`.
  Match both connection edges by a unique link alias, **not** the nearest
  timestamp. Never reuse a link alias for a reconnect. A disconnect without
  a known start or with a start in the same millisecond counts but contributes
  no lifetime. Duplicate failure times for one owner/session are ambiguous
  and rejected; do not invent timestamps to separate them. Use `forward_failed`
  only for an explicit native forwarding failure to that owner, once per
  incident, not each line of a `NoConnectionError` traceback. Neither a
  detached caller timeout nor a broker connection error qualifies.
- Only the selected session and owner count, from the first mesh request
  through the last mesh primary or independent sample. Failure offsets are
  relative to the **last** request, so earlier burst failures are negative.
  An in-window failure sets `peers` to `fault` even with incomplete logs.
  It confounds the interval, not necessarily the individual request. Confirm
  request identity separately before claiming that a specific RPC failed.
- Link edges and same-clock lifetimes measure churn, not forwarding failure.
  An earlier disconnect with no observed open link at the start, any in-window
  connect or disconnect, incomplete coverage or boundary uncertainty downgrade
  `clear` to `unknown`. No recorded disconnect does not prove a link was up.
  Silence never upgrades `unknown` or `fault`. Keep the independent `network` verdict:
  [#173 handshake evidence](../TROUBLESHOOTING.md#one-panel-times-out-connecting-to-the-broker-while-others-connect)
  cannot be inferred from native peer records, or vice versa.

#### Build a record from an exported bus log

[`tools/summarize_peer_churn.py`](../../tools/summarize_peer_churn.py) is a
read-only, stdlib-only summariser for a leader bus log you already exported
(for example `journalctl -o short-iso-precise`, `short-unix` or
`short-monotonic`). It reads `--file` or stdin, prints JSON and never prints
raw peer IDs, hostnames or PIDs:

```sh
python3 tools/summarize_peer_churn.py --file "$leader_bus_log" \
  --connect '<regex with (?P<peer>...) and optional (?P<link>...)>' \
  --disconnect '<regex with (?P<peer>...) and optional (?P<link>...)>'
```

Peers become aliases `1..n` in first-appearance order. Each gets line counts
for `No available client for peer` and `Could not forward request to owning
device`, failure incidents (failure lines for one peer within `--incident-ms`
of the incident's first line, default 1000, count once), connects,
disconnects, unpaired disconnects, link lifetime `count`/`min`/`median`/`max`
and first/last offsets from the log's first timestamp. `--alias-key PATH`
writes the private alias-to-ID map to a new mode-0600 file and refuses to
overwrite one. Keep that file with private evidence.

The line patterns are **assumptions to validate** against your own log. The
two failure patterns default to the wording quoted in #225 and take the token
after it, without trailing `.`, `:`, `!` or `?`, as the peer ID. Override them with `--no-client` and
`--forward-failed`. Connect and disconnect lines have no default because their
format is not documented here: without `--connect`/`--disconnect` the report
has failures only. Every pattern needs a named `peer` group. A `link` group
pairs edges by connection; without one, a disconnect pairs only when exactly
one connection to that peer is open, otherwise it is unpaired. Lines without
a leading timestamp are counted in `untimed_matches` and skipped;
`out_of_order_lines` counts timestamps that went backwards. Events are then
sorted by time.

Add `--owner <peer-id> --origin <log timestamp of trace 0 ms>
--uncertainty-ms N` to also emit `peer_window` for that owner in the shape
above, with owner, session and fresh link aliases numbered from 1. `--origin` must use the
log's timestamp format, and a log that mixes formats is refused. Owner
events before `--origin` are dropped and counted in
`owner_events_before_origin`. `coverage_ms` stays `null` unless you pass
`--coverage-complete`, which asserts that the log is one uninterrupted native
session with no gaps: the tool cannot prove that. You still need the verified
load-to-owner mapping, the clock alignment and the session bounds described
above; the summariser only turns the log into rows.

### Separate operator evidence

- **#173:** The [October recovery record](../live-issue-investigation-2026-10-23.md#2026-10-26-follow-up-on-ap-recovery)
  lacks the announced 48-hour watch. Account for each half-hour interval per
  affected panel and an unaffected control: broadcast reception, broker-host
  connectivity, gaps, recurrence and trigger coverage. Record fresh
  panel-to-broker MQTT sessions and command delivery separately. Reverse TCP
  success or a shorter generic watch cannot establish this.
- **#225:** Retain the private owner-to-peer correlation, peer service/uptime,
  discovery and path evidence alongside leader forwarding failures, detached
  RPC outcomes and recovery times. Confirm forwarding on the affected owners
  and repeat the paired traces under established peer health. Neither a
  display miss during the intentional hold nor #173 establishes a peer cause.
- **#164:** Keep each pair linked privately to the exact candidate, rollback,
  resources, restoration and soak record. Do not transfer fixed-layout results
  to release-link conversion. Record partial and independent-target coverage,
  disposition of the primary miss and separate physical evidence or
  `unmeasured` before sign-off and any baseline finalization.

## Finalizing baselines and handling failures

Keep every panel's retained baseline until the rehearsal and responsiveness
results are recorded and signed off. Finalization purges retained
credential-bearing material and removes that panel's recovery path; it is not a
status reset. Finalize each panel explicitly by its baseline name. #169 tracks the
ownerless-restored finalization edge case, which needs explicit operator
reauthorization rather than deletion.

Classify an attempt as failed or inconclusive if identity drifts, fresh health is
absent for 90 seconds, a resource limit is breached, native UI behavior
deteriorates, commands lose intent, final state is wrong, response thresholds are
missed, unexpected restarts or reconnects occur, or rollback is no longer
provable. Record the cause, roll back affected panels where needed, and start a
new window only after the disposition is recorded. Do not waive a failure because
retained availability remains online.

## Next release

Complete the rollback and responsiveness work on one panel before updating
others. Give the release a distinct semantic version and the next release
ordinal. HACS installs this integration from the release zip, so it cannot load
an unreleased commit. To canary a build before it becomes the latest release,
publish it as a non-latest prerelease at the reviewed commit.

## Evidence template

Keep public evidence generic. Store credentials, private topology, panel and
transaction identifiers, raw topics and logs, and retained journals only in the
operator's private evidence location. Publish sanitized timing summaries and
path/hash manifests where appropriate.

```text
Decision: PASS / FAIL / ABORTED / INCONCLUSIVE
Timestamp and operator/reviewer:
Release tag / commit / version / ordinal selected for this window:
Loaded-HA integration and payload manifest digests:
Panel layout / per-component digests / versions, before and after:
Installed unit and resource-limit verification:
Retained baseline state and private evidence reference:
Automatic repair held during rehearsal: yes / no
Rollback duration / restored identity / fresh-health evidence:
Return to current release: finalize and update times, new baseline state:
Starting load state / restored load state:
Predefined response and reliability thresholds:
Sequential / burst / partial-command observations:
API acceptance / wired HA / mesh HA / independent entity / physical observation times:
Mesh write status / RPC acceptance if available / deadline and any re-arm:
Queue-wait / RPC / timeout / session-rebuild deltas and process identity:
Physical slider latency: measured evidence reference / unmeasured
Failures, disposition and renewed qualification window:
Baseline finalization decision and per-panel record:
```
