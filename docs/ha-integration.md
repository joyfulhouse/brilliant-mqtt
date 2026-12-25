# Home Assistant companion integration

> **Which Brilliant?** This integration is for **Brilliant Smart Home Control** — the in-wall touchscreen control panels (1–4 switch and plug-in models) made by **Brilliant NextGen, Inc.** ([brilliant.tech](https://www.brilliant.tech), San Mateo, CA). It is **not** affiliated with the Australian **"Brilliant Smart"** lighting brand (smart plugs/bulbs/cameras) or any other "Brilliant" product. It replaces the panel's HomeKit-Controller path with a local MQTT / Home Assistant bridge.

A small Home Assistant **custom integration** that manages the lifecycle of the
on-panel `brilliant-mqtt` agent across your fleet — deploy, OTA-survival repair,
version updates, and removal — all from the HA UI. It lives in this repo under
[`custom_components/brilliant_mqtt/`](../custom_components/brilliant_mqtt) (at the
repo root for HACS compliance; its py3.14 tooling and tests are in `ha/`).

## What it manages (and what it does not)

The integration manages **the agent, not the devices**. Your lights, switches,
sensors, and panel controls continue to arrive as **native MQTT-Discovery
entities published by the agent itself** — exactly as they do without the
integration. The integration adds nothing to that data path and is not in the
loop for state or commands.

What it adds is **fleet lifecycle**: it talks to each panel over SSH (root,
password-only) to install/update/repair the agent, and it watches each panel's
MQTT availability (LWT) and retained bridge-meta topic to drive an automatic
post-firmware-OTA repair. If you remove the integration, the agents keep running
and the device entities are unaffected.

One config entry represents the Brilliant MQTT **fleet**. It stores the single
broker profile and installation-global Home Assistant control settings. Each
panel is a Home Assistant config subentry with its own pinned SSH identity,
address, root password, stable MQTT slug, and feature overrides. Management
entities still attach to the **same HA device** the agent publishes, so they
appear on the existing per-panel device page.

## Install

### Via HACS (custom repository)

1. In HACS → **Integrations** → ⋮ → **Custom repositories**, add
   `joyfulhouse/brilliant-mqtt` with category **Integration**.
2. Install **Brilliant MQTT Fleet Manager**, then restart Home Assistant.
3. Add it under **Settings → Devices & Services → Add Integration → Brilliant
   MQTT**. Add the integration once; later panels use its native **Add panel**
   action, shown as **Add Brilliant panel**.

HACS installs the release zip, whose contents extract straight into
`config/custom_components/brilliant_mqtt/`. The zip bundles the agent payload
(the agent package, vendored py3.10 MQTT wheels, the systemd unit, and a
`VERSION` file) used for deploy/update/repair — you do not stage anything by
hand.

### Manual (release zip)

Download `brilliant_mqtt.zip` from the
[latest release](https://github.com/joyfulhouse/brilliant-mqtt/releases) and
extract it into `config/custom_components/brilliant_mqtt/` so that
`manifest.json` sits at the root of that folder. Restart Home Assistant and add
the integration as above.

## MQTT prerequisite

MQTT remains the lightweight transport between Home Assistant and every panel,
so configure one broker before adding Brilliant MQTT. Choose either supported
path:

- **Home Assistant Mosquitto add-on (Recommended):** install and start the
  official `core_mosquitto` add-on first.
- **Existing MQTT broker:** use a compatible local, remote, or hosted broker.
  This path is at the same setup level and never requires `core_mosquitto`.

For either path:

- connect Home Assistant's MQTT integration to the broker first;
- create a dedicated, non-owner Brilliant username/password instead of reading
  or reusing Home Assistant's hidden generated MQTT credential;
- enter a LAN hostname/IP and TCP port the panels can resolve and reach (an
  internal app hostname may work only inside Home Assistant); and
- keep Home Assistant's effective MQTT Discovery prefix fixed at
  `homeassistant` for current agent compatibility.

The two choices normalize to the same broker profile and run the same
behavioral validator. It checks Home Assistant MQTT readiness, the dedicated
Brilliant credential, panel-client → Home Assistant and Home Assistant →
panel-client traffic, Discovery writes, retained delivery, and cleanup.
Panel provisioning later repeats the relevant checks from a staged,
non-active agent before activation.

Failures are stage-specific and secret-safe. Correct the reported
prerequisite, follow the linked cause/check/fix/retry guidance, and retry:
[Home Assistant MQTT unavailable](install/mqtt-broker.md#ha_mqtt_unavailable),
[authentication](install/mqtt-broker.md#fleet_auth_failed),
[panel → Home Assistant](install/mqtt-broker.md#panel_to_ha_timeout),
[Home Assistant → panel](install/mqtt-broker.md#ha_to_panel_timeout),
[Discovery ACL](install/mqtt-broker.md#discovery_write_denied),
[retained messages](install/mqtt-broker.md#retained_message_invalid), or
[cleanup](install/mqtt-broker.md#cleanup_failed).

The integration never installs or starts `core_mosquitto`, creates accounts,
edits ACLs, or modifies broker configuration. It supports plaintext TCP,
strict system/public-CA TLS, and strict custom-CA TLS; TLS verification never
falls back to plaintext. The
[MQTT broker prerequisite](install/mqtt-broker.md) has the two-principal ACL
table and transport details.

## Onboarding a panel

Initial setup is fleet-first:

1. Choose **Home Assistant Mosquitto add-on (Recommended)** or **Existing MQTT
   broker**, then enter the dedicated Brilliant broker profile.
2. Home Assistant runs the identical behavioral validation described above.
   A failure creates no Brilliant entry or panel side effect.
3. After validation succeeds, a **Fleet features** step offers one optional
   **Enable Home Assistant control and scenes** checkbox. It defaults off and
   must be chosen here if the first panel should run the scene bridge;
   changing that flag after panels exist requires a guided agent rollout.
4. Home Assistant then creates and durably verifies an empty Brilliant MQTT
   fleet. Only then does it chain into the first **Add Brilliant panel** flow.
5. Enter only the panel address and root password. Home Assistant obtains the
   SSH host key before authentication, pins that exact candidate for the
   authenticated inspection, and shows the detected fingerprint and panel
   facts before provisioning.
6. Give the panel a friendly name. Home Assistant allocates its immutable MQTT
   slug and the next unused positive mesh priority automatically.
7. Provisioning snapshots the current state, stages the candidate release,
   validates MQTT from the panel path, activates it, and waits for fresh
   availability, metadata, state, and Discovery. A failed candidate is rolled
   back.

If first-panel setup fails or is cancelled, the validated empty fleet remains
available for retry; broker settings do not need to be entered again. To add
another panel, open the existing Brilliant MQTT fleet and use its native **Add
panel** action, shown as **Add Brilliant panel**. Later additions use the same
panel flow and never repeat broker settings, optional-feature choices, raw JSON,
or mesh priority.

The MQTT slug and mesh priority remain stable after creation. Renaming changes
only the display name; it does not rename topics, devices, entity unique IDs,
or the stored management identity. Optional components and overrides are
configured after the base panel is healthy.

The staged software checks do not claim qualification across every Brilliant
firmware and network combination. Pilot and soak one panel before expanding
the fleet.

### Panel onboarding errors

The **Open troubleshooting** link on the panel connection and confirmation
screens returns here. Leave the failed flow open while correcting the reported
condition; the form keeps only a stable error code and never retains raw SSH,
broker, command, or credential text.

- `cannot_connect`, `host_unreachable`, or `panel_authentication_failed`:
  confirm root SSH is enabled, the address is reachable from Home Assistant,
  and the root password is current. Retry the same form.
- `host_key_missing`, `host_key_malformed`, `host_key_unsupported`, or
  `host_key_fingerprint_invalid`: stop and verify the panel firmware and SSH
  service. Do not bypass host-key verification.
- `host_key_changed` or `panel_identity_mismatch`: stop and verify the physical
  panel and address. Use **Replace physical panel** only for an intentional
  replacement whose old and new fingerprints you can review.
- `firmware_unknown`, `unsupported_architecture`, `unsupported_python`,
  `unsupported_panel_toolchain`, `insufficient_memory`, or
  `insufficient_storage`: correct the reported compatibility prerequisite
  before retrying; the integration has not activated a candidate.
- i350 / aarch64 panels remain unofficial. During **Add Brilliant panel**, an
  experimental opt-in (default off) can admit that one panel; the armv7l
  gate is otherwise unchanged. Voice is refused on aarch64. The i.MX6 Wi-Fi
  last-resort reset is skipped when `sdhci-esdhc-imx` is absent.
- `i350_bus_check_failed` stops an experimental installation before staging.
  Let the panel finish booting and retry. The [i350 diagnostic](brilliant-panel/i350-support.md)
  checks the bus service, socket and firmware library import.
- Broker, TLS, authentication, ACL, retained-message, and MQTT timeout codes
  link directly to their error-specific section in the
  [MQTT prerequisite guide](install/mqtt-broker.md).
- `stage_failed`, `preflight_failed`, `activation_failed`, or `health_failed`:
  the candidate did not become the committed release. Correct the stable cause
  and retry only after the flow reports that rollback completed.
- `rollback_failed`, `recovery_failed`, `journal_failed`, or
  `config_entry_storage_unavailable`: stop panel mutations, repair Home
  Assistant storage if indicated, and follow the persistent Brilliant MQTT
  repair issue before retrying. Do not delete the fleet entry to bypass the
  recovery journal.

<a id="inspection_failed"></a>
#### `inspection_failed`

- **Cause:** A panel identity or compatibility inspection failed unexpectedly,
  so the integration discarded the raw exception and stopped before changing
  the panel.
- **Check:** Confirm the panel remains reachable over root SSH, then inspect
  Home Assistant's Brilliant MQTT logs for the inspection stage and verify the
  panel firmware and free resources.
- **Fix:** Restore SSH/panel responsiveness or the reported compatibility
  prerequisite. If the stable code repeats on an otherwise healthy panel,
  collect secret-redacted Home Assistant diagnostics and report the failure.
- **Retry:** Reopen the same panel action after the panel is healthy. No
  candidate release was activated by this failed inspection.

<a id="provisioning_failed"></a>
#### `provisioning_failed`

- **Cause:** Provisioning hit an unexpected failure after its transactional
  safety path began; the integration attempted recovery and exposed no raw
  command, exception, or credential text.
- **Check:** Confirm there is no active Brilliant MQTT recovery issue, verify
  the prior panel release is healthy, and inspect the stable provisioning stage
  recorded in Home Assistant.
- **Fix:** Complete any reported recovery first, then correct the panel,
  storage, or network dependency identified for that stage. Do not delete the
  fleet entry or manually remove the recovery journal.
- **Retry:** Start **Add Brilliant panel** again only after recovery is clear
  and the prior release is healthy.

<a id="service_crash_looping"></a>
#### `service_crash_looping`

- **Cause:** The panel already has the agent installed, and its bridge (or a
  Wi-Fi or bus watchdog) kept restarting during the pre-change service check
  (crash-looping). No safe rollback baseline can be taken for a bridge that
  cannot stay up, so the integration stopped before changing anything. No
  agent code, unit or configuration was changed, and no baseline is kept.
- **Check:** On the panel, `journalctl -u brilliant-mqtt -n 50` (or the
  watchdog's unit). Likely causes are missing or changed broker credentials, or
  a broker the panel cannot reach.
- **Fix:** Restore the old bridge's health and retry. After any provisioning
  recovery is settled and retained baselines are explicitly finalized after
  sign-off, an existing HA panel owner can turn off both watchdog switches and
  use the supported `brilliant_mqtt.uninstall` action, then re-add the panel.
  Uninstall restores virtual slider state before removing agent files. Without
  an HA panel owner, preserve the installation and collect redacted diagnostics
  for maintainer assistance; do not manually remove files or recovery artifacts.
  See [TROUBLESHOOTING.md](TROUBLESHOOTING.md#add-or-update-fails-with-service_crash_looping).
- **Retry:** If it was a one-off restart and the service now stays up, simply
  retry. If the release needed an explicit override, that override was
  consumed and a retry needs a fresh approval.

<a id="rebind_identity_unchanged"></a>
#### `rebind_identity_unchanged`

- **Cause:** **Replace physical panel** reached the same pinned SSH identity
  already stored for this panel, so it is not a physical replacement.
- **Check:** Compare the displayed address with the intended panel and confirm
  whether only its address or root password changed.
- **Fix:** Use **Change address** for a network-address change or **Repair SSH
  credentials** for a password change. If both changed, supply the optional new
  address in **Repair SSH credentials** to verify the pinned identity and save
  both values together. Do not force an identity rebind.
- **Retry:** Close the replacement flow and start the matching focused panel
  action. No identity, credential, or panel setting was changed.

Provisioning waits at most 30 seconds for the shared operation lock. If it reports
`transaction_in_progress`, inspect provisioning diagnostics, allow the current
operation or recovery to finish, and retry. Waiting does not cancel the owner.
Existing-journal recovery uses the same overall 300-second deadline as explicit
recovery and preserves the journal if it cannot verify completion.

## Fleet and panel configuration

Open **Configure** on the fleet entry for focused, single-owner settings:

- broker and fleet credential;
- Home Assistant control;
- scenes and the default scene panel;
- fleet repair defaults;
- the fleet **diyHue CA certificate**, inherited by every panel (including
  panels added later) that has no Hue CA override of its own; and
- mesh priorities under **Advanced**.

An empty fleet may accept a validated broker-profile change, and an unchanged
profile may be revalidated. Once panels exist, a changed broker endpoint, TLS
profile, or credential is deliberately deferred to a guided multi-panel
operation. The integration refuses the edit instead of leaving a mixed-broker
fleet. Broker edits also fail closed while an Add panel flow, provisioning
journal, or unreadable journal is active; see
[broker host and blocked broker changes](install/mqtt-broker.md#broker-host-for-panels).

Each panel subentry has focused day-two actions:

- **Rename** changes its display name only.
- **Change address** and **Repair SSH credentials** first fetch the candidate
  host identity and require it to match the stored fingerprint before a
  password is sent.
- **Local components** lists the saved selections for this panel. Choose a
  Wi-Fi watchdog, bus watchdog or Hue CA recovery action, review its effects
  and explicitly confirm installation or removal. Browsing makes no panel
  connection. Set the fleet or panel diyHue CA before installing its helper.
  Removing the helper leaves the saved setting and any CA already added to
  the Hue trust bundle intact. The device switches use the same manager.
  If a change is unverified, check Repairs and retry the same switch action.
  A saved selection alone does not prove a service is running.
- Legacy **Voice satellite** uses a separate download and the panel microphone.
  Manage it from the device switch. No replacement plugins are qualified.
  The [plugin contract](design/plugin-metadata-contract.md) remains offline.
- **Configure > Advanced > Assign a dashboard** saves a local plan for one
  physical touchscreen. Select the panel and enter `/lovelace/0` or a path
  such as `/dashboard-wall/overview`. Do not paste a full URL, credentials,
  query string or fragment. Choose **Plan only** to save without enabling
  plugins. Repeat for each panel. Reopen the same page to edit or clear a
  plan; reassign explicitly after replacing a panel. Saving does not contact
  the panel, start a renderer, or replace the stock display. See the
  [client pin and approval steps](design/plugin-metadata-contract.md#dashboard-assignments).
- An active Voice wake word changes through the **Wake word** selector. To
  change an active Voice host override or Hue CA certificate, disable that
  component, edit the override, and enable it again; the flow refuses a silent
  stored/running mismatch.
- **Rebind replaced/reflashed panel** is the only path that may accept a
  different SSH identity. It displays the old and new fingerprints for
  deliberate confirmation while preserving the panel's MQTT slug and
  management identity.

Normal repair, update, and address changes never auto-repin a new host key. An
unexpected mismatch fails closed; verify the address and network before using
the explicit rebind action.

A not-yet-migrated legacy panel entry (one config entry per panel) keeps its
own **Reconfigure** action. It opens a menu of focused sections — **Panel
connection**, **MQTT broker**, **Components and features**, **Home Assistant
control and scenes**, and **Advanced (mesh priority)** — so you edit only the
section you picked; everything else stays untouched. Every field is prefilled
with the stored value, and password fields left blank — or holding only
whitespace — silently keep the stored credential (stored secrets are never
redisplayed). Because blank means "keep", reconfigure cannot clear a stored
password back to empty; anonymous MQTT is not a supported broker profile.
Section saves are verified against the pinned SSH host key and pushed to the
panel over SSH.

<a id="rebind_blocked_by_panel_onboarding"></a>
### Rebind blocked by panel onboarding or recovery

- **Cause:** Another panel onboarding/recovery transaction owns the durable
  provisioning journal, or Home Assistant cannot prove that journal is
  readable and empty.
- **Check:** Finish or cancel the visible **Add Brilliant panel** flow, then
  inspect Brilliant MQTT repair issues and Home Assistant storage health.
- **Fix:** Let the existing transaction commit or complete its verified
  rollback. Repair unreadable Home Assistant storage before replacing a panel.
- **Retry:** Start **Rebind replaced/reflashed panel** again only after no panel
  onboarding/recovery issue remains. The blocked attempt changed no identity,
  credential, or panel setting.

<a id="legacy_fleet_migration"></a>
## Migrating legacy panel entries into the fleet

Installs that predate the fleet keep one config entry per panel. New panels can
only be added through the singleton fleet entry, and fleet creation aborts with
`legacy_migration_required` while any legacy entry exists. The
`brilliant_mqtt.migrate_to_fleet` action consolidates every legacy entry into
one fleet entry with one panel subentry each. While legacy entries remain, a
**Brilliant legacy panels can be consolidated** repair issue points here.

Migration is operator-triggered and config/registry-only. It **never contacts a
panel**: no SSH, reinstall, restart, or env rewrite. Everything that identifies
a panel stays byte-for-byte identical: the MQTT slug, the mesh priority, every
entity ID and entity unique ID (each panel's `management_id` is its old entry
ID), the MQTT-discovery device and its `mqtt` association, and disabled/hidden
entity flags. The panel's host, root password, pinned SSH host key, components,
cadences, Voice and Hue CA overrides move into its subentry. The broker profile
and Home Assistant control/scene settings move to the fleet once. When every
legacy panel has the same valid Hue CA certificate, it also becomes the fleet
diyHue CA certificate, so panels added later inherit it.

1. **Dry run** (the default changes nothing):

   ```yaml
   action: brilliant_mqtt.migrate_to_fleet
   data:
     dry_run: true
   ```

   Call it with a response, for example from **Developer tools → Actions**. An
   `eligible` response lists the anchor entry (the smallest entry ID, which
   becomes the fleet entry), each panel's planned subentry ID, fingerprint, and
   mesh priority, and the fleet defaults. A `conflicts` response lists every
   blocker with its field, code, and affected entry titles. Responses never
   contain passwords, usernames, CA bodies, or host keys.
2. Resolve every conflict (below), then dry-run again until it is `eligible`.
3. **Migrate** with `dry_run: false`. A `migrated` response names the fleet
   entry and the removed sibling entry IDs. Running it again returns
   `already_migrated`.

Repair timing defaults (`auto_repair`, `offline_grace_minutes`,
`repair_cooldown_minutes`) become fleet defaults using the most common value.
A panel whose old value differed keeps it as a per-panel override.
`trust_host_key_changes` has no fleet equivalent. Runtime caches such as
`last_firmware` and `ha_mirror_retire_verified` are not carried.

### Migration conflict codes

| Code | Meaning | Fix |
|---|---|---|
| `duplicate_mesh_priority` | Two panels share a positive mesh priority (`detail` is the value). The fleet requires unique positive priorities; `0` may repeat. | Open **Reconfigure → Advanced (mesh priority)** on all but one listed panel and choose an unused priority. That also pushes the priority to the panel. |
| `global_mismatch` | A fleet-wide value differs between entries: a broker field (`mqtt_host`, `mqtt_port`, `mqtt_username`, `mqtt_password`, `mqtt_tls_enabled`, `mqtt_tls_ca`, `broker_kind`) or `ha_control_enabled`, `ha_control_label`, `room_overrides`, `ha_control_domains`, `max_mirrored_entities`, `scene_panel`, or `scene_actions`. The listed entries are the ones that differ from the majority. | Reconfigure the listed entries (**MQTT broker** or **Home Assistant control and scenes**) to the shared value. |
| `trust_host_key_changes_enabled` | The legacy auto-repin option is on. Fleet panels never auto-repin. | Turn **Trust host-key changes** off in that entry's options. |
| `missing_host_key` / `invalid_host_key` | No pinned SSH host key, or one the fleet cannot accept (only canonical `ssh-ed25519`/`ssh-rsa` lines). | Run one successful repair so the legacy entry pins the panel's key on first connect. |
| `duplicate_fingerprint` / `duplicate_slug` | Two entries pin the same panel identity or use the same MQTT slug. | Remove the stale duplicate entry. |
| `unknown_scene_panel` | The shared default scene panel is not one of the migrating panels. | Set **Default scene panel** to an existing slug. |
| `invalid_panel_slug` | The slug is `mesh` or not a valid fleet slug (lowercase, up to 64 characters). | Remove that entry, migrate the others, then add the panel again through the fleet. |
| `ha_mirror_retirement_pending` | Legacy HA-mirror state is still present, so its verified removal has not finished. | Let the retirement repair succeed first (see the `ha_mirror_retired` issue). |
| `invalid_value` / `unsupported_legacy_field` / `unsupported_ssh_username` / `provisioning_marker_present` / `entry_disabled` / `unsupported_entry_version` / `fleet_entry_present` | The entry holds data the fleet cannot represent losslessly, or it is disabled. A fleet entry cannot be merged with legacy entries. | Correct or remove the listed entry. Re-enable disabled entries first. |

The action also reports runtime blockers it checks itself:
`provisioning_in_progress`, `retained_canary_present` (finalize or roll back the
retained canary first), `config_flow_in_progress` (close open
Reconfigure/options dialogs), `entry_not_recoverable` (restart Home Assistant),
`foreign_registry_entity`, `mqtt_unavailable`, and `panel_operation_in_progress`
(a repair or update holds the panel-operation lock for more than two minutes).

### Interruption and recovery

The migration first waits for any running panel repair or update. It then
raises a setup fence and unloads every legacy runtime, and plans from those
exact unloaded entries, so an edit made while it waited is migrated rather than
lost. Next it converts the anchor, adds the subentries, moves the integration's
entity and device registry entries, and sets up the fleet runtime. It requires
every planned panel's runtime to start. Only then does it record the commit
point, and only after that does it remove the other legacy entries one at a
time.

The journal is a private, atomically written file
(`.storage/brilliant_mqtt.migration`) and is the single source of truth. Every
journal write is re-read from the file and compared, and a corrupt journal is
never mistaken for a missing one. Home Assistant writes config entries and the
registries lazily, so the migration does not trust them. At every startup until
it is confirmed, recovery re-applies the journaled target idempotently: forward
once committed, otherwise removal of every migration artifact. A finished
migration keeps a `complete` journal, with the fence lowered, until a later
startup loads exactly that state from disk. Only then is the journal, with its
credentials, deleted.

While a migration runs or awaits recovery:

- The fence keeps every Brilliant entry from starting (a reload or setup retry
  returns "not ready"). Only the anchor being verified, or the committed fleet,
  may start, so legacy and fleet runtimes never run side by side.
- Reconfigure, options, and panel flows abort with `migration_in_progress`.
- An entry edited anyway before the anchor is converted aborts the migration
  (`aborted`, `entry_changed_during_migration`). The legacy set restarts with
  the edit kept.
- Reversal only removes migration artifacts. It restores the anchor from its
  snapshot only if the anchor was converted, so an edit to any other entry
  survives.

| Result | Meaning |
|---|---|
| `migrated` | One fleet entry; siblings removed. |
| `reverted` | A failure before the commit point removed every migration artifact and every legacy entry is running again. `error` holds the stable code. |
| `reverted_config_only` | The configuration is restored, but the listed entries did not start. A **Brilliant legacy panels restored but not running** issue appears; it clears once they start (including by Home Assistant's own retry). |
| `aborted` | An entry changed before anything was converted; nothing was migrated. |
| `ambiguous` | The commit write could not be read back. The journal and the fleet are kept, the siblings stay fenced, and the next start (or the action) re-reads the journal and finishes. Nothing is reversed. |
| `incomplete` | The fleet is committed, but sibling removal did not finish. The fleet keeps running, the remaining siblings stay fenced, and the next start (or the action) finishes the removal. |
| `recovery_failed` | The journal could not be settled. Every uncommitted entry stays fenced, and a **Brilliant fleet migration needs attention** issue shows the code. |

- Startup recovery runs before any Brilliant entry loads. If it fails, the fence
  stays up. Fix the cause shown in the repair issue (for example storage
  permissions or free space), then run the action again with `dry_run: false`.
  That resumes the same recovery, including confirming a finished
  (`complete`) migration or reversal, and starts the fenced entries. Restarting
  Home Assistant does the same. A restart is only required for an unreadable
  or corrupt journal, which must be repaired or removed first. A dry run never
  changes the fence or any issue.
- Restored legacy entries start without contacting their panel, including on
  Home Assistant's automatic setup retries and after a restart. The obligation
  is stored durably (`.storage/brilliant_mqtt.migration_quiet`) before anything
  can set them up, and each entry leaves it only after a quiet setup succeeds.
  The one-time legacy HA-mirror retirement audit is skipped until then and runs
  again at the next ordinary restart. Stored data is not changed. Recovery
  writes this obligation before it restores anything, and before it confirms
  a finished reversal. If the write fails, recovery stays unresolved: the
  fence stays up and no entry or registry is changed. A completed reversal's
  journal is left exactly as it was; a fresh reversal may first have recorded
  `reversing`. An unreadable or unwritable obligation file fails closed:
  every Brilliant entry starts quietly. A **Brilliant restored panels stay in
  quiet mode** issue keeps the deferral visible.
- An unreadable or corrupt journal fails closed. Nothing starts until the file
  is repaired or removed.
- Home Assistant 2026.10 gave every device a single owning config entry. It
  split each shared panel device into two twins with the same identifier
  (`mqtt`, `brilliant_panel_<slug>`): one owned by the MQTT entry (MQTT
  entities), one owned by the legacy entry (management entities). Both recorded
  the legacy entry as `composite_primary_config_entry`. The migration supports
  both registry models.
  - The management twin moves to the fleet panel's subentry. Its ID, entities,
    and customizations are unchanged. HA had already cleared its
    `has_composite_identifiers` when the management entities re-registered.
  - The MQTT twin keeps its owner, its entities, and its
    `has_composite_identifiers`.
  - When a sibling legacy entry is removed, HA clears
    `composite_primary_config_entry` on both of that panel's twins. The anchor
    panel's twins keep pointing at the anchor, which is now the fleet entry.
  - Home Assistant 2026.10+ refuses to move a device that has child devices.
    The migration reports `device_has_child_devices` as a blocker before
    changing anything.

## Entities

Each panel's device gains nine management entities (three diagnostic, six
control), plus two more scene entities when the fleet's **Enable Home
Assistant control** option is on (production default: off):

| Entity | What it is |
|---|---|
| `update.brilliant_<panel>_bridge` | Agent **update** entity. Installed version comes from the panel's retained bridge-meta (`agent_version`); latest from the bundled payload's `VERSION`. Installing updates the panel and checks the selected watchdogs. A watchdog whose code already matches the bundle can keep its earlier version and release ordinal. |
| `binary_sensor.brilliant_<panel>_bridge_health` | Bridge **health** (device class `problem`). `on` = needs attention (offline past grace with auto-repair off, a repair step failed, or a repair ran but the bridge stayed offline). Attributes: `reason`, `availability`. |
| `button.brilliant_<panel>_repair_bridge` | **Manual repair** — restores the unit/env and starts the agent (installs agent code first if missing), bypassing the auto-repair cooldown. If the agent is running but the panel is still `offline`, it also [restarts the agent](#manual-repair-restarts-a-stuck-agent). It never replaces installed code; see [Repair never changes installed code](#repair-never-changes-installed-code). |
| `button.brilliant_<panel>_reboot_panel` | **Reboot panel** (device class `restart`) — captures a secret-safe diagnostics summary over SSH, then reboots the panel. Typed service-journal categories and probe metrics are saved before volatile logs disappear; raw log text is never persisted. |
| `switch.brilliant_<panel>_voice_satellite` | **Voice satellite** — enable installs and starts the satellite; disable uninstalls it. |
| `select.brilliant_<panel>_wake_word` | **Wake word** — choose `okay_nabu` (default), `hey_jarvis`, or `hey_mycroft`; changing it restarts the satellite. |
| `switch.brilliant_<panel>_wi_fi_watchdog` | **Wi-Fi watchdog** — enable installs and starts the on-panel Wi-Fi watchdog daemon (auto-recovers lost Wi-Fi: reconnect → restart networking → reboot as a last resort, see [CONFIGURATION.md → Wi-Fi watchdog](CONFIGURATION.md#wi-fi-watchdog)); disable uninstalls it. |
| `switch.brilliant_<panel>_bus_watchdog` | **Bus watchdog** — enable installs and starts the on-panel bus-health watchdog daemon (reboots the panel if the Brilliant message bus stays wedged 30+ minutes, gated on the bridge being active and the network being up, see [CONFIGURATION.md → Bus-health watchdog](CONFIGURATION.md#bus-health-watchdog)); disable uninstalls it. |
| `switch.brilliant_<panel>_hue_ca_recovery` | **Hue CA recovery** — enable installs and starts the on-panel diyHue CA recovery oneshot+timer (re-appends your diyHue bridge's CA to the panel's pinned Hue trust bundle after every OTA, see [CONFIGURATION.md → Hue CA recovery](CONFIGURATION.md#hue-ca-recovery)); requires a diyHue CA certificate: the fleet's **diyHue CA certificate** (Configure on the fleet entry) or a per-panel one in **Panel overrides**, which wins. Enabling with neither configured fails closed with `hue_ca_cert_missing` before contacting the panel. Disable uninstalls it. |
| `select.brilliant_<panel>_scene` | **Scene** — the panel's Brilliant scenes, populated from its accepted MQTT catalog. Changing it only updates the HA-local selection; it publishes no command. Created only when the fleet's **Enable Home Assistant control** option is on. |
| `button.brilliant_<panel>_run_selected_scene` | **Run selected scene** — runs the selected scene with blocking execution confirmation. Available only while the scene transport, catalog, and a selection exist. Created only when the fleet's **Enable Home Assistant control** option is on. |

The two scene entities are part of the HA control plane and scene bridge —
canonical semantics, MQTT contract, and safety model live in
[the scene bridge guide](brilliant-panel/home-assistant-integration.md).

Entity ids follow the panel's HA device name (`Brilliant <panel>`).

**The integration and bundled bridge agent share a release number** starting
with 0.14.0. Updating the integration in HACS makes the new payload available
after Home Assistant restarts. Each panel keeps running its installed agent
until you update that panel. Check its **Bridge** update entity to compare the
installed agent with the bundled version. During a staged rollout or after a
rollback, those two values can differ. Older releases also shipped some
integration updates with an earlier agent version.

### Follow a Bridge update

Open the panel's **Bridge** update entity in Home Assistant. Its details
show the native progress bar and a short status message. Multiple Bridge
installs in the same HA instance run in request order. **Queued #1** is
next after the active install. Waiting panels show an indeterminate bar
and their retry deadlines have not started. A connection retry keeps the
active panel's place while the manager releases SSH for other work.
Direct services such as `brilliant_mqtt.redeploy` keep their own behavior.

The percentage follows the manager's reported milestones. Waiting for panel
access, connecting, checking versions, protecting rollback, transferring,
applying changes and checking health can take different amounts of time.
After 15 seconds in one stage, the message shows elapsed time in 15-second
increments (`stage_elapsed_seconds`). This includes retry waits in that
stage. Only the active install has a stage timer. The percentage can stay
steady while HA waits for backup verification or a fresh health report.

The transfer count includes bytes already verified on the panel. After
a connection drop during a bridge upload, HA can resume the same update
at the first missing byte. For example, a verified 90% upload needs only
the last 10%. If the partial file is missing or its contents differ, the
count restarts at zero. The panel checks the full SHA-256 before extraction.
A retry countdown is approximate. When
it reaches zero the next attempt may still be waiting for panel access.

In **Developer Tools → States**, look for `in_progress`, `update_percentage`,
`release_summary`, `update_stage` and `update_outcome`. Waiting installs
also expose `queue_position`. During an install, `attempt`, `next_attempt`,
`retry_in_seconds`, `bytes_sent` and `bytes_total` appear when applicable.
Completion clears the bar. Check the installed version reported by the
panel. On failure, follow the summary and inspect Repairs before retrying.
For a retained rollback, review the [canary procedure](canary-rollback.md)
and preserve the backup. The outcome remains visible until the next install
or reload. A Home Assistant restart or a reload of the integration drops waiting
installs, and nothing continues them. The entity then shows `update_outcome:
dropped` for an install that was last seen waiting, or `interrupted` for one that
was running, until the next install, restart or reload. In both cases check the
installed version and Repairs before you request it again.

### Detached input sliders

For sliders opted in through the agent's `VIRTUAL_SLIDERS_JSON`, use the
**Slider Mode** select or publish a mode name to
`brilliant/<panel>/virtual_slider/<slider_id>/set_mode`. Each slider remembers
its selection across restarts. For example, a six-speed controller on the
first faceplate slider can start with this configuration.

```json
[{"slider_id":"fan","slider_index":0,"default_mode":"stepped","num_steps":6}]
```

| Mode | Behavior |
| --- | --- |
| `virtual_dimmer` | Continuous brightness from 1 to 255 with existing brightness, step and swipe events. Configuration and commands still accept `virtual`. Update automations that read the published mode to match `virtual_dimmer`. |
| `stepped` | Snaps to the nearest of `num_steps` positions (default 5, range 1–255). Emits `step_1` through `step_N` on a change. The MQTT event also includes `previous_step` and a signed `step_delta` (for example `-2` from step 5 to step 3) for controls that only accept up/down presses. Small reversals near a boundary keep the current step. |
| `gesture_50` | Returns to half of `max_raw` (normally 500). The Action event is `swipe_up` above center or `swipe_down` below. The MQTT event includes `step_delta` of 1 or 2 respectively for cycle controls. |
| `passthrough` | Restores the saved original slider assignment, which may be a local load or another device. |

For stepped and gesture modes the agent waits 0.40 seconds after the last
movement before acting. Set `settle_window_s` to change this delay, or to
zero for immediate feedback (the dimmer default). Tap classification has a
separate `tap_window_s` of 0.45 seconds by default.

Use the **Action** entity or the non-retained MQTT topic
`brilliant/<panel>/virtual_slider/<slider_id>/event` for automations. The
`event_type` is `single_tap`, `double_tap`, `triple_tap`, `quadruple_tap`
or `quintuple_tap` for a tap sequence. Classification waits for a quiet
window after the last tap; it is not a measurement of hardware latency.
If the switch reports hardware doubles via a scene, set `scene_double_tap`
to its scene ID. A double scene followed by one raw tap within the window
counts as a triple. Set `scene_single_tap` only when a scene supplies the
single taps **instead of** raw toggles. Startup and older scene timestamps
are ignored. Re-selecting the active mode does not interrupt a sequence.

Virtual modes keep the hosted input on even when its MQTT light is off.
An off signal within 750 ms of slider movement is treated as bottom contact
and selects minimum brightness or step 1. Switching between virtual modes
does not reset this window. Gesture mode still returns to center.
This behavior does not force a physical relay on. Confirm load
behavior on the actual installation before relying on continuous power.

#### Report a slider event sequence

To report how a slider classifies a gesture (#246), capture its Action events
with the read-only helper from a checkout of this repository. It subscribes to
one panel's slider event and state topics and the bridge meta topic for a
bounded window, then disconnects. It never publishes. Broker settings come from
the same `MQTT_*` variables the agent uses; the password is read from
`MQTT_PASSWORD` or prompted for, never taken as an argument and never stored.

```sh
MQTT_HOST=<broker> MQTT_USERNAME=<user> \
  uv run --frozen python -m tools.capture_slider_events --panel <panel> --seconds 60 --expect double
```

Add `MQTT_PORT=8883 MQTT_TLS_ENABLED=1` (and `MQTT_TLS_CA_FILE=<ca.pem>` for a
private CA) for a TLS broker. `<panel>` is the slug in `brilliant/<panel>/...`.
During the window, swipe once, then double-tap (or triple-tap with
`--expect triple`). If the slider sets `settle_window_s` or `tap_window_s` in
`VIRTUAL_SLIDERS_JSON`, pass them as `--settle-window` and `--tap-window`;
otherwise the report labels the documented defaults as not read from the panel.

To replay instead of connecting, pass `--from-file` with either a timestamped
`mosquitto_sub -F '%U %t %p'` dump of the same three topics or a Home Assistant
`/api/history/period` JSON export of the slider's Action and Slider Mode
entities. File mode needs only the Python standard library. A history export
restates each entity's state at the start of its window; the helper skips that
restated earlier Action event and says so in the report.

The report omits the panel, broker, slider and deployment IDs, diagnostics and
wall-clock time. It lists each event with its offset in milliseconds, the agent
and firmware versions, the mode, both windows, and evaluates whether the capture
shows a single settled swipe followed by the intended multi-tap with no extra
bottom tap. Events before the first swipe are listed but not evaluated. A `seq`
gap or a mode change makes the result inconclusive. Exit status is 0 for yes,
1 for no, 3 for inconclusive and 2 for a usage or connection error. Offsets are
broker receive times, not measured hardware latency.

## Services

All three target devices (`target: device → integration: brilliant_mqtt`) and
fan out across every targeted panel:

| Service | What it does |
|---|---|
| `brilliant_mqtt.repair` | Restore unit/env from known-good sources and start the agent, or restart one that is running but `offline` (same as the repair button). Failures are escalated per panel, not raised. |
| `brilliant_mqtt.redeploy` | Install the bundled agent payload when its release identity is admitted, then restart; identical code preserves the installed selection. |
| `brilliant_mqtt.uninstall` | Stop, disable, and **remove** the agent from the panel (explicit only — never on entry removal). |

`redeploy` and `uninstall` attempt **every** targeted panel and then raise one
aggregated error naming any that failed (so a single bad panel never silently
skips the rest of a fleet wave).

For a supervised pilot only, `brilliant_mqtt.rehearse_update` is a separate
admin action that restarts the incumbent and **installs the admitted update**
on one panel. It requires one `update_entity`, the verified SSH `fingerprint`,
`confirm_update: true` and a response-enabled call. It never defaults to the
fleet. See the [pilot procedure and timing](canary-rollback.md#incumbent-restart-pilot-off-by-default).

### Release identity admission

Update, redeploy, repair, bridge installation, and selected watchdog writers share
one release policy. Equal code digests keep the installed code and layout. Different
code requires a strictly greater, known `release_ordinal` on both sides, except for
the first upgrade from a pre-ordinal release. An incumbent with unknown ordinal
auto-admits only when its version is a strict `X.Y.Z` below 0.11.0 and the
candidate has an ordinal and a strict `X.Y.Z` version of 0.11.0 or newer, and
only on the Update entity, `redeploy`, and panel provisioning, which run the canary
and retain a rollback baseline. Repair (automatic, button, or service), bridge
installation, component installation, and post-OTA refresh never auto-admit; they
report `release_identity_blocked` for a pre-ordinal panel until it is updated. A
`release_override` cannot waive that refusal; update the panel without one. Equal
version strings do not establish identity, and digests are never ordered by age.
When both ordinals are known, a strictly greater candidate ordinal is authoritative
even if the version strings are equal or the incumbent version is a prerelease or
unparseable. The strict version checks apply to unknown-ordinal admission; they do
not override the reviewed ordering encoded by known ordinals.
Admission happens before the operation stages a CA or changes configuration.
Same-code configuration repair preserves the live unit, or restores a missing
release-layout unit from `current`, without selecting the bundled legacy unit.

#### Repair never changes installed code

Only the canaried paths (the Update entity, `brilliant_mqtt.redeploy`, and panel
provisioning) replace installed bridge or watchdog code; they capture a rollback
baseline first. Repair (automatic, button, or service), post-OTA refresh, and
component enablement install code only where none is installed, and keep
installed code even when the loaded bundle carries a newer release. For a panel
whose installed release is older than the bundle, repair restores that release's
own unit from `current` (or its staged copy in a legacy layout), rewrites the
environment, and starts the services. Watchdogs are handled the same way. If the
installed release's unit cannot be found, repair reports
`release_config_source_missing`. Enabling a watchdog whose installed code differs
from the bundle reports `release_update_required`. Update the panel to change its
code. Loading a new integration release therefore never rolls the new code out
to panels that go offline or receive firmware updates.

While a panel has a retained rollback baseline in any state, including `soak`
and `restored`, these paths do not install code either. Repair of a panel with
no agent code and enabling a missing watchdog are refused with
`baseline_retained_finalize_first`. Non-code repair of the installed release
still runs. A baseline counts as retained when the panel holds the on-panel
marker or Home Assistant holds a retained record for that panel's slug or pinned
host key. Both the local catalog and the device switches also refuse watchdog
removal while a baseline is retained. Complete recovery or canary sign-off and
finalize the retained baseline before removing either watchdog.

Existing installations are enrolled by hashing their selected code trees. Their
ordinal is initially **unknown**, even if their `VERSION` matches the bundle.
An unparseable, missing, prerelease, or 0.11.0-or-newer incumbent version with
unknown ordinal requires explicit approval for a change to different code.
Automatic pre-ordinal admission writes a private metadata-only
`auto-admit-<transaction>.json` record before deployment and logs one INFO line
with the panel, components, versions, and ordinals (never digests). It does not
change baseline retention or the canary rollback process.

#### Recovering a stopped pre-ordinal bridge

The canaried update snapshots the panel and captures a rollback baseline before
any write. The snapshot probe samples `ActiveState`, `SubState` and `NRestarts`
for the three core services with one batched `systemctl show` every 0.5 seconds.
While any core service runs it watches for about 13.5 seconds, longer than the
shipped restart delays (5 seconds for the bridge, 10 seconds for the watchdogs),
so a restart in that window normally shows up as an `auto-restart` sample
(the span from the previous round's start through the current round's end must
not exceed 4 seconds). It stops after about a second once two consecutive rounds
show every service stopped. If a unit is still `activating` at the end of the
normal window, the sampler can wait for startup within the same 40 seconds and
32 rounds. This requires all other units to be settled or also activating,
with no auto-restart or change in any sampled restart counter. The sampler
keeps the original observations; a unit still in transition at the cap fails
the probe.
Each install or update on an existing panel takes two
snapshots, about 27 seconds. A service whose last sample is `active` or
`reloading` counts as running; `inactive` or `failed` counts as stopped. A unit
that showed `auto-restart` (or whose restart counter rose by two or more) is
crash-looping: even if agent files are absent, the update stops with
`service_crash_looping` before any write (see
[`service_crash_looping`](#service_crash_looping)). A last sample that is still
transitional (`activating`, `deactivating`) or `unknown`, or any malformed or
slow reading, fails the probe itself (`snapshot_probe_failed`). Retry once the
unit has settled. For an installed panel, the baseline capture then requires the
bridge to be running and `/etc/brilliant-mqtt.env` to exist. If the bridge is
stopped or the file is missing, it stops with `baseline_correlation_unsupported`
before any write. A
panel with no agent layout at all is exempt from the baseline requirement. The
requirement holds because rollback restarts the restored bridge with the retained
environment and waits for a fresh MQTT session.

In 0.11.1 only, Repair would auto-admit, re-lay the unit and restart a stopped
legacy bridge; 0.11.0 already blocked it with `release_identity_blocked`. Repair
can no longer replace pre-ordinal code, so a pre-0.11.0 panel whose bridge is
`inactive` or `failed`, or whose environment file is missing, needs one of these:

1. **Start the bridge, then update.** If the unit and environment file are still
   present, start `brilliant-mqtt` on the panel. Once
   `systemctl is-active brilliant-mqtt` prints `active`, run the Update entity or
   `brilliant_mqtt.redeploy` without an override.
2. **Remove the watchdogs, uninstall, then update.** If the bridge cannot start:
   1. Turn off the panel's **Wi-Fi watchdog** and **Bus watchdog** component
      switches, for whichever of them are on. Uninstall removes only the bridge,
      and a watchdog unit left under `/etc/systemd/system` keeps the agent layout
      installed, so the update would still stop with
      `baseline_correlation_unsupported`.
   2. Run `brilliant_mqtt.uninstall` for that panel. The panel must have no
      retained baseline (`baseline_retained_finalize_first` otherwise). This stops
      and removes the agent's unit, environment and `/var/brilliant-mqtt`,
      including the old identity records.
   3. Run the Update entity. The panel now has no agent layout, so the canary
      takes an empty baseline and installs the current release with its ordinal.
      Rollback of that update returns the panel to the uninstalled state.
   4. After the canary soak, finalize the retained baseline. While it is retained,
      turning a watchdog on is refused with `baseline_retained_finalize_first`.
   5. Turn the watchdog switches back on. Each installs the current release.

   The bridge is offline from the uninstall until the update completes, and the
   watchdogs are off until the baseline is finalized and they are turned back on.

Neither path loosens the gate: every code replacement still runs through the
canary.
On-panel records live under `/var/brilliant-mqtt/.release-identities/` (directory
0700, records 0600), with one identity for each independently selectable bridge or
watchdog. Records contain version, ordinal, digest, deployment ID, and layout;
they contain no broker or SSH credentials. These permissions are not encryption.

A `release_identity_blocked` error includes a `release_override` object. Review
the intended candidate, then call `brilliant_mqtt.redeploy` with **exactly one**
panel target and that exact object in the `release_override` field. It binds the
panel, incumbent digest/layout, candidate identities, and transaction. A changed
identity requires a fresh object. Approval is durably recorded and consumed once,
including when a later deployment step fails; automatic repair never inherits it.
The override approves a particular replacement without asserting which code is
newer. Normal multi-panel redeploy remains available without an override.

Release maintainers assign and review `deploy/RELEASE_ORDINAL` alongside payload
changes, increasing it for each new release. The build copies this integer
verbatim beside `VERSION`, and the existing payload-release manifest hashes it.
The first ordinal-bearing release is 0.11.0; legacy unknown identities are never
treated as ordinal 0. The build does not derive an ordinal from time, version,
Git, or a digest.

Two further services run existing Brilliant scenes and modes:

| Service | What it does |
|---|---|
| `brilliant_mqtt.run_scene` | Run a scene on a panel and wait (up to 16 s) for confirmed execution — not just publication. `scene_id` must exist in the panel's current catalog. |
| `brilliant_mqtt.set_mode` | Set a mode on a panel with the same confirmation semantics. |

Both take an optional `panel` (defaulting to the configured scene panel) and
reject unknown fields and unknown IDs. Full semantics, error conditions, and
YAML examples: [scene bridge guide → Services](brilliant-panel/home-assistant-integration.md#services).

### Read HA Kiosk reports

If an independently managed [HA Kiosk](https://github.com/MikeI-Code/brilliant-ha-kiosk/blob/v1.7.2/docs/INTEGRATION.md)
already publishes to Home Assistant's MQTT broker, an administrator can run
**Developer Tools → Actions → Brilliant MQTT Fleet Manager: Read HA Kiosk reports**.
Copy the node from the existing `brilliant_kiosk/<node>/kiosk_state` topic.
The node starts with `brilliant_` followed by the first 12 characters of the
Brilliant device ID. It differs from the fleet panel slug. Only the upstream
default MQTT base is supported.

```yaml
action: brilliant_mqtt.kiosk_status
data:
  node: brilliant_0123456789ab
```

The action listens for up to three seconds on eight exact topics, then
unsubscribes. It returns the reported `kiosk_state` (`active`, `disabled`,
`failed` or `not_installed`) and `availability` (`online` or `offline`).
Only an `active` and `online` report includes `screen` values for `display_state`,
`backlight` (0–15), `screensaver`, `night_mode`, `motion_wake` and `smart_dim`.
Missing or invalid values are `null`. If all are missing, check the node,
broker connection and read permissions.

Retained messages can outlive the kiosk. Even `active` and `online` together
cannot establish current health, screen ownership or successful rollback.
There is no ongoing subscription, credential setup, installation or screen
handoff. Continue using the existing installer for lifecycle operations.
See the [pilot blockers](design/ha-kiosk-evidence.md) for details.

## Events

The integration fires `brilliant_mqtt_event` on the HA event bus. Every event
carries `panel`, `entry_id`, and a `type`; the table lists the per-type extras.
(Scene and mode executions fire the separate `brilliant_mqtt_scene` and
`brilliant_mqtt_mode` events — see
[scene bridge guide → Events](brilliant-panel/home-assistant-integration.md#events).)

| `type` | Meaning | Extra data |
|---|---|---|
| `panel_updated` | Panel **firmware** changed (seen on the bridge-meta topic). | `old_firmware`, `new_firmware` |
| `repair_started` | A repair began. | `trigger` (`auto` / `button` / `service`) |
| `repair_succeeded` | The bridge came back online after a repair. | — |
| `repair_failed` | A repair could not complete or the bridge stayed offline. | `reason` (`unreachable` / `host_key_changed` / `repair_step_failed` / `still_offline`) |
| `needs_attention` | The panel needs a human (escalation). | `reason` |
| `agent_updated` | The agent was updated to a new version. | `version` |
| `panel_rebound` | An explicit replacement-panel identity rebind was durably committed. | `old_fingerprint`, `new_fingerprint` |
| `host_key_repinned` | Legacy panel entry only: its compatibility option auto-trusted a changed key. New fleet panels never auto-repin and require explicit rebind. | `new_host_key` |

Example — notify on anything that needs a human, and on repair outcomes:

```yaml
automation:
  - alias: "Brilliant bridge needs attention"
    trigger:
      - platform: event
        event_type: brilliant_mqtt_event
        event_data:
          type: needs_attention
    action:
      - service: notify.mobile_app
        data:
          title: "Brilliant panel {{ trigger.event.data.panel }}"
          message: "Needs attention: {{ trigger.event.data.reason }}"

  - alias: "Brilliant repair outcome"
    trigger:
      - platform: event
        event_type: brilliant_mqtt_event
        event_data:
          type: repair_succeeded
      - platform: event
        event_type: brilliant_mqtt_event
        event_data:
          type: repair_failed
    action:
      - service: notify.mobile_app
        data:
          title: "Brilliant {{ trigger.event.data.panel }}"
          message: "Repair {{ trigger.event.data.type.split('_')[1] }}"
```

## Fleet repair defaults

These defaults are owned once by the fleet and read live:

| Option | Default | What it does |
|---|---|---|
| **Auto-repair** (`auto_repair`) | `true` | On: outage past the grace period triggers automatic repair. Off: outage only notifies. |
| **Offline grace minutes** (`offline_grace_minutes`) | `10` | How long a panel may stay `offline` before repair/escalation kicks in. |
| **Repair cooldown minutes** (`repair_cooldown_minutes`) | `60` | Minimum gap between automatic repairs, preventing tight-loop repairs on a flapping panel. The manual repair button bypasses this. |

Seven **HA control and scene** settings (enable flag, entity label, room
overrides, domains, entity cap, default scene panel, scene actions) are also
stored once on the fleet rather than copied into panel subentries. Their
validation rules and defaults are canonical in the
[scene bridge guide → Configuration](brilliant-panel/home-assistant-integration.md#configuration).
Choose the enable flag during initial broker validation. Once a panel is
installed, that flag remains fail-closed until the guided agent rollout ships;
the other fleet control fields update live.

## Voice satellite

A Brilliant panel can act as a **Home Assistant ESPHome voice satellite**
(on-panel wake word + mic + speaker). STT, the conversation agent, and TTS all
run in your existing HA Assist pipeline — the panel is backend-agnostic.

**Quick start:**
1. After the base panel is healthy, open **Panel overrides** and set the initial
   wake word plus a Home Assistant host override only if needed.
2. Open **Components** to reach the panel's device controls, then turn on the
   **Voice satellite** switch. Use the **Wake word** selector for later active
   wake-word changes. To change the active host override, turn Voice off, edit
   the override, and turn it on again.
3. HA auto-discovers the satellite over zeroconf — accept the ESPHome device
   discovery, then assign an Assist pipeline under **Settings → Voice
   assistants**. The resulting device is managed by HA's built-in **ESPHome**
   integration; brilliant_mqtt remains MQTT-only and is not involved in the
   voice data path.

**Key facts:**
- Wake words bundled: `okay_nabu` (default), `hey_jarvis`, `hey_mycroft`.
- The satellite payload (~57 MB) is downloaded from the matching GitHub release
  asset and installed under `/var/brilliant-voice/` (OTA-persistent). It is
  cached after the first panel, so fleet installs are fast.
- If voice is enabled and the satellite goes missing (e.g. after a filesystem
  wipe), a `voice_missing` repair issue is raised — press **Repair** or the
  repair button to redeploy.
- `VOICE_HA_HOST`: only needed when the panel can't resolve your HA URL's
  hostname (e.g. a segmented IoT VLAN). Format: `hostname=ip`. Blank = use the
  panel's DNS.
- AEC (echo cancellation) ships **off** — the mic is closed during TTS, so
  normal use has no echo; AEC is only for barge-in.
- Resource-capped (`Nice=5`, `MemoryMax=300M`, `CPUQuota=100%`,
  `OOMScoreAdjust=500`) so wake inference can't starve the touchscreen UI.
  Coexists with the panel's built-in Alexa via ALSA mic sharing.

For the full guide (requirements, troubleshooting, advanced config) see
[docs/voice.md](voice.md).

## The OTA repair state machine

**Summary:** going offline arms a grace timer → if still offline when it
expires and auto-repair is on (cooldown elapsed) → SSH in, install missing
agent code (never replacing installed code), rewrite unit + env from known-good
sources, `enable --now` the
service → wait for LWT to flip back online → `repair_succeeded` or
`repair_failed` + `needs_attention`.

**Key behaviors:**
- Config is always **regenerated** from the stored fleet and panel subentry,
  never read back from the panel — so a repair also heals config drift.
- A firmware change on the bridge-meta topic fires `panel_updated` and
  re-stages the config copies under `/var`.

<a id="manual-repair-restarts-a-stuck-agent"></a>
**Only a manual repair restarts a running agent.** `enable --now` starts a
stopped agent but does nothing to one that is running and stuck. The **Repair
bridge** button and the `brilliant_mqtt.repair` action therefore also restart the
agent's service, never the panel, if all of this is true:
- The agent was already running when the repair began.
- The panel's availability is `offline`, not `online` or unknown.
- Home Assistant is connected to the MQTT broker.

The last two are checked again right before the restart. Pressing the button again
while the panel is still `offline` restarts the agent again, so give it a minute or
two to connect. Automatic repair never restarts a running agent: the panel may be
offline only because it can't reach the broker, and the agent keeps retrying that
by itself.

**Caveat — repair can't fix bus-lib drift.** Repair restores configuration and
the unit; it does not change the agent code. If a firmware OTA changed the
on-panel message-bus API such that the agent can no longer communicate, the
service will start but the bridge won't come back online. The recovery timer
transiently probes the service journal (raw output is discarded), then fires
`repair_failed` (`reason: still_offline`) and `needs_attention`, because the
agent itself needs a code fix — deploy a new release via the update entity or
`redeploy`.

<a id="retained-ledger"></a>
**Retained-ledger fault.** If the agent cannot read or durably persist
`/var/brilliant-mqtt/state/owned-topics.json` (including a write that stalls
for more than 10 seconds), it remains fail-closed and
publishes retained bridge metadata with `"degraded":"retained_ledger"` at QoS
1. Home Assistant creates one needs-attention repair issue and suppresses the
generic offline auto-repair loop so it cannot replace the useful storage
diagnosis. Check panel storage capacity, the state-directory permissions, and
the agent journal. Repair the storage or ledger deliberately; do not discard
the ledger casually because it is the ownership inventory for safe retained
topic cleanup. After restart, ordinary bridge metadata clears the issue.

## Security model

**Key points:**
- Each root password is stored only in that panel's HA config subentry (same
  exposure class as `secrets.yaml`). Protect the HA host accordingly. It is
  never shared across panels and is redacted from diagnostics.
- On first add, Home Assistant performs an unauthenticated SSH key exchange,
  derives the fingerprint, and pins that exact candidate before authenticating.
  This prevents a key swap between discovery and password use, but the first
  address is still trust-on-first-use; add panels from a trusted network and
  review the displayed fingerprint. Every later connection verifies the
  stored key **before** sending a password.
- Single auth attempt per connect (`client_keys=None`,
  `preferred_auth=("password",)`, keyboard-interactive disabled) so a wrong
  password can't burn through a lockout threshold.
- The integration only writes paths it owns: `/var/brilliant-mqtt/**`
  (including the Wi-Fi watchdog code, and `/var/brilliant-mqtt/bus_watchdog/**`
  for the bus watchdog, when enabled, content-addressed public MQTT CA files
  under `/var/brilliant-mqtt/tls/`, and the retained-topic ledger under
  `/var/brilliant-mqtt/state/`), `/var/brilliant-voice/**` (when voice is
  enabled), `/etc/brilliant-mqtt.env` (mode `0600`; its staged restore copy is
  also `0600`), `/etc/brilliant-voice.env`
  (mode `0600`), and the systemd units
  `/etc/systemd/system/brilliant-mqtt.service` /
  `brilliant-voice.service` / `brilliant-wifi-watchdog.service` /
  `brilliant-bus-watchdog.service`. The running bridge itself (not the
  integration) also stamps a liveness heartbeat to the tmpfs path
  `/run/brilliant-mqtt/bus-heartbeat`, cleared on every reboot.

**Host-key changes fail closed.** Normal repair, update, address, and credential
flows never auto-repin. If a panel was deliberately replaced or reflashed,
verify the new fingerprint and use its explicit **rebind** action; an
unexpected change should be investigated as a wrong address or possible
impostor.

See also [ARCHITECTURE.md](ARCHITECTURE.md) and
[reference/deployment.md](reference/deployment.md).

Historical watchdog releases before 0.10.1 may lack their own `VERSION` marker.
For a legacy fixed installation only, a missing watchdog marker inherits the same
panel's installed bridge version when it is a strict stable release before
0.11.0. An explicit `unknown` marker, standalone watchdog, or release-link layout
does not receive this inference. The watchdog's own live bytes still determine
its digest, and its ordinal remains unknown.
Once such a watchdog is recorded, it keeps that version while its code is
unchanged, even after the bridge has been updated.

Turning a watchdog off removes its unit and code but keeps its identity record.
From 0.18.6 on, the panel then counts as having no such watchdog. Up to 0.18.5,
turning it back on, or updating the bridge while it was off, could stop with
`release_identity_read_failed`.

Agents 0.6.0 and older do not report a deployment ID, so a rollback to them could
not be verified. The managed update stops with `baseline_capture_failed` before
it changes the agent, and the old agent keeps running. Use the documented path:
turn both watchdogs off, uninstall, then update. That update can only be rolled
back to the uninstalled state, not to the old agent.

An `auto-admit` audit record records admission only (`record_type: admission`,
`deployment_status: not_recorded`). It does not establish whether deployment
subsequently completed. Use the installed identity and health verification to
confirm the deployed release.

For a stopped pre-ordinal bridge, remove **both** watchdogs before uninstalling
and running the canaried update, then restore the desired watchdog selections.
A unit can remain on disk even when its Home Assistant switch reports off. In
Developer tools > Actions, explicitly call `switch.turn_off` for that watchdog
entity; repeated turn-off attempts still remove the remote unit. Resolve any
reported removal failure before updating. Do not manually delete the provisioning
journal or finalize an unverified rollback to bypass the baseline checks.
