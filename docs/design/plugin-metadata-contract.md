# Plugin metadata contract, version 1

The [component-plugin design](component-plugins.md) separates catalog validation
from per-panel activation. Configure > Advanced > Managed plugins exposes the
default-off `plugins_enabled` option. Switching it on only exposes the catalog.
No real releases, inventories or firmware qualifications ship. Opening the
form or opting in does not contact a panel.

## Dashboard assignments

**Configure > Advanced > Assign a dashboard** is available with plugins off.
Choose one physical panel. Enter `/lovelace` or a hyphenated dashboard slug
such as `/dashboard-wall`, followed by an explicit view such as `/0` or
`/overview`. Each segment starts with an ASCII letter or digit and contains
up to 64 letters, digits, underscores or hyphens. Slashes are separators, not
trailing delimiters. No other URL syntax, percent escapes or whitespace is
accepted. This checks syntax, not whether the dashboard exists or is authorized.

The HA fleet stores `dashboard_assignments` by subentry ID. Each record binds
the panel slug, verified SSH fingerprint, path and optional reviewed manifest
SHA-256. Changed or ambiguous physical identities do not inherit plans.
`plugin_dashboard.assignment_for(entry, subentry_id)` returns the current
assignment or `None`; `assignment.renderer_config()` emits only the fields in
`ha/tests/fixtures/kiosk_renderer_hall.json`. The trusted renderer supplies its
own Home Assistant origin and access policy. It renders at 360 x 640 CSS pixels
with device scale factor 2 for a 720 x 1280 ARMv7 touchscreen. Only the
stdlib client belongs on the panel; framebuffer geometry and BGRA/zlib frame
transport are not operator-editable HA settings. A plan is neither a
credential nor a grant to start a renderer or hand off the display.

For an independently qualified profile, first opt in under **Managed plugins**,
then select a reviewed client in **Assign a dashboard**. Saving the pin still
does not install anything. Reopen **Managed plugins**, select that same panel,
check the path, permissions and exact manifest digest, and explicitly confirm.
Re-pin before a manual update or rollback. Disable before changing the path or
clearing a plan. Recovery and removal do not require a plan or a catalog. On
setup, an active client whose panel review or build receipt was withdrawn
requests stock handback, as a withdrawn catalog release does.

The integration release must review the `ha_kiosk` manifest and artifact
size/digest, and include the exact build receipt bytes under the manifest
digest in `plugin_bundled.KIOSK_INVENTORIES`. The expected archive is
`brilliant-ha-kiosk-client-<version>.tar.gz`; its receipt has `sha256`,
`size_bytes`, and an ordered `files` array (path, size_bytes, sha256, mode).
Only `bin/ha-kiosk-client` (0755) and `brilliant_kiosk_client/*.py` (0644)
are admitted. Never fetch a receipt as a trust root. A separate kiosk review
must bind the physical fingerprint, helper hash, firmware, ARMv7 architecture
and approved manifests. HA checks these before contact and rechecks the
selected assignment during rollout. The existing adapter and independent
helper still have to verify live eligibility, the staged tree and stock
restoration before takeover. Neither a real release nor a review ships here.

## Private room handoff

Kiosk activation additionally requires an unchecked-by-default **Share this
view** confirmation for this operation. A selected release, a saved plan,
an old journal or an old stream is never a grant. No production provider is
registered. The normal integration cannot start a client without both trusted
providers. Stock recovery is independent of the browser and the relay.

`FleetManager(..., room_streams=(host.open, panel.open))` accepts two async
openers. Each receives an immutable `RoomBinding(panel, fingerprint, path,
manifest_sha256, generation, transaction_id, boot_id)` and must independently
verify its peer and readiness before returning a fresh `RoomStream(binding,
channel, valid, start=None)`. Matching metadata alone is not authentication.
`binding.renderer_config()` contains only the assigned slug, path and viewport.
The operator must supply an independently authorized renderer with the intended
view already loaded, a reviewed client, trusted private transport, a qualified
firmware profile and proven local rescue. Never forward a login page.

The host prepares first (30 seconds). Only after durable intent does the
panel opener wait for the helper's matching ownership generation, including
local proof of restoration (120 seconds). A provider must honor cancellation,
release any untransferred resources and invalidate its grant on peer, boot,
identity, generation or permission changes. The relay owns the transferred
connected Unix stream sockets. `valid()` must be synchronous, cheap, and return
exactly `True` on the HA loop. Optional synchronous `start()` callbacks run
only after both sides validate, panel first. The host should defer its frame
pump until then. The relay neither dials nor listens. The panel must validate
the decoded frame; only an acknowledgement of a forwarded frame establishes
readiness. The helper's independent health, generation and post-commit probe
checks still apply.

`FleetManager.revoke_room(subentry_id)` withdraws authority on the HA loop.
Stream loss, local return, malformed framing, expired acknowledgements or
revocation close both channels. The manager requests stock handback against
the exact recorded operation; stale completions cannot recover over a new
owner. A failed handback retains the journal and a repair issue. Shutdown
fences the streams; independent local rescue must work even if HA disappears.
HA restart requests stock recovery instead of reopening a session. Update,
enable and rollback each require new confirmation, matching pins and fresh
streams; re-pinning alone never retargets an existing session.

## Managed lifecycle

Reopen Managed plugins, choose a panel, then review a specific operation,
publisher, pinned release, permissions, stock targets and resource profile.
The manager compares the reviewed selection to the live fleet and journal
inside the shared lifecycle and SSH locks. Only one installed plugin is
permitted per panel. All starts require fresh confirmation, an eligible
adapter probe and verified inventory. The transport uses the existing host
key, never automatic repinning. Installed or pending plugin state stays bound
to the identity that started it; only after verified removal may an explicit
rebind manage the panel under its new pin. A change of boot or firmware requires
stock recovery before a new explicit activation. No boot or repair path starts code.

`plugin_bundled.py` holds reviewed bytes and policy. `plugin_registry.py`
maps exact manifest digests to reviewed inventories and statically maps
plugin/adapter names to trusted integration code. HTTPS downloads cannot
redirect or exceed the catalog byte count. The HA private trust store retains
revision, catalog digest, publisher/key bindings, minimum safe versions and
revocations independently of release rollback and purge. Every fleet setup
records the bundled catalog, opted in or not, so an integration rollback cannot
revive a revocation that an interim release recorded. A previous release
must still be in the accepted catalog. A missing or invalid catalog cannot
authorize a start; stock recovery remains available.

`plugin_lifecycle.py` records intent before the adapter may mutate stock.
The adapter owns on-panel persistence, service isolation, resource and
privacy enforcement, independent rescue and verified stock restoration.
HA checks transaction, generation, ownership, boot and release in the reply
and probes again before committing. A lost or ambiguous response preserves
the pending journal. A refusal before intent is recorded raises no repair
issue; pending, recovered or unreadable journals do. On setup, pending
operations and withdrawn active releases request stock handback, never a
replay of activation. A repair issue
survives entry removal for re-adoption with the same identity. Core update,
uninstall and rebind require completed plugin removal. Disable keeps the
verified release, remove requires cleanup proof, and purge additionally
clears preferences. Unconfirmed cleanup cannot authorize a new start.

`ha/tests/test_plugin_flow.py` and `ha/tests/test_plugin_lifecycle.py` exercise
the HA path offline. They do not qualify an adapter, firmware or pilot panel.

## Manifest

The manifest has exactly the fields illustrated in component-plugins section 3.
All fields are required, including empty capability arrays. Unknown fields at
any level fail validation. Input is strict UTF-8 JSON, at most 65,536 bytes,
with duplicate object keys, non-JSON numeric constants and nesting deeper than
16 levels refused. Lists have at most 128 items and string lists reject repeats.
Metadata strings are printable ASCII, nonempty and at most 2,048 characters;
IDs match `[a-z][a-z0-9_]{0,63}`. A plugin ID cannot be an existing component
ID (`bridge`, `voice`, `wifi_watchdog`, `bus_watchdog`, `ha_mirror`, `hue_ca`),
a protected core name in that grammar, or contain `watchdog`. `conflicts` is a
list of distinct plugin IDs under the same rule and cannot name the plugin itself. Schema and API versions must be integer `1`
(booleans do not count). Release versions are exact `major.minor.patch` decimal
triples without leading zeroes; aliases, ranges and prerelease tags are refused
in this first contract.

Artifact SHA-256 values are 64 lowercase hex characters. URLs require HTTPS,
no user information or fragment, and an exact reviewed scheme/host/port origin
for artifacts. Limits are 64 MiB compressed bytes, 256 MiB expanded bytes and
4,096 files, all positive integers. Entrypoints are canonical relative paths
without parent traversal, backslashes or command arguments. Offline staging
requires the entrypoint to be a regular file in the verified inventory.
Origin comparisons use scheme, host and effective port tuples, preserving
bracketed IPv6 URL syntax and treating implicit HTTPS port 443 as explicit 443.
An origin grant cannot contain a path other than `/`, or a query.
Literal fragment delimiters are refused even when the fragment is empty;
origin grants also refuse empty query delimiters. Artifact query strings and
an encoded `%23` path character remain valid syntax.

Compatibility requires nonempty architecture and firmware-profile lists;
architectures are `armv7l` or `aarch64`, Python is `3.10`, and manager/bridge
APIs are `1`. A compiled-in `ValidationPolicy` supplies reviewed firmware,
runtime adapter, resource-profile and health-profile IDs and exact origins.
All its allowlists default empty. Tests use explicit fake profiles; these are
not shipped catalog entries or qualified firmware.
For replacements, `ValidationPolicy.qualified_firmware_profile` binds the
replacement allowlist and topology to exactly one reviewed firmware profile.
It defaults to `None`, which admits no replacement. A replacing manifest must
declare exactly that one profile; recognizing another profile ID does not
extend this qualification. The parsed manifest preserves its profile tuple,
and the pure guard independently checks the binding. Nonreplacement metadata
may declare multiple recognized profiles. No real qualification is supplied.

Capabilities are declarations, not runtime grants or recorded consent:

- `network_egress` names exact reviewed HTTPS origins; listeners remain empty.
- Microphone, camera and personal media must be `false` until their detailed
  capture and external cessation contracts exist. Display takeover is boolean.
- Provider accounts and plugin-delivered secrets remain empty.
- HA layout is `none` or `configured_dashboard`, reads may contain
  `configured_entities`, and actions remain empty.
- Bus reads may contain `own_panel_summary`; writes may contain
  `own_wired_on_intensity`. They declare semantic scope and create no bus path.
- Hardware is limited to `display`, `backlight` and `touchscreen`.
- Display ownership is one declaration. With `display_takeover` false, hardware
  and screen surfaces are empty. With it true, the manifest must replace a stock
  unit, include `display` hardware and own at least one screen surface, so
  disable, rollback and uninstall always have a stock owner to hand back to.
- Media disk bytes and lifetime seconds must both be integer zero.

Ownership surfaces are the screen surfaces listed in section 3; topics are
restricted to `plugins/<manifest id>`. Replacements have exactly `target`,
`kind`, `identity` and `firmware_adapter`, with only `systemd` syntax supported.
Replacement identities and traversed replacement dependencies retain the narrow
`service`, `timer`, `socket`, `target` and `slice` grammar; broader configuration
recognition does not make other unit types eligible replacements.
Repeated replacements fail. A replacement must match a complete reviewed
`Replacement` tuple; the default replacement allowlist is empty.

## Catalog

Catalogs are reviewed data bundled with an integration release. `parse_catalog`
is a pure validator of that already trusted input, not an external catalog
loader or signature verifier. Publisher/key IDs identify review provenance;
including an ID does not authenticate an external document. Third-party
signatures, expiry, monotonic persistence and common activation admission are
later slices. Do not expose this parser as approval of a downloaded catalog.

A version 1 catalog object has exactly:

| Field | Value |
| --- | --- |
| `schema_version` | Integer `1` |
| `revision` | Integer from 1 through 2,147,483,647 |
| `entries` | Array of exact release records |
| `revoked_manifest_sha256` | Array of manifest digests |
| `revoked_artifact_sha256` | Array of artifact digests |
| `revoked_publisher_keys` | Array of publisher/key IDs |

Every release record has exactly:

| Field | Value |
| --- | --- |
| `id`, `version`, `publisher` | Identity matching the parsed manifest |
| `publisher_key_id` | Reviewed publisher/key ID |
| `review_revision` | Integer from 1 through 2,147,483,647 |
| `manifest_sha256` | SHA-256 of the **exact raw manifest bytes** |
| `artifact_sha256`, `artifact_size_bytes` | Exact digest and positive size matching the manifest |
| `license` | Nonempty printable license identifier/expression |
| `source_url` | HTTPS source link |
| `support_owner` | Support owner ID |
| `firmware_evidence` | Nonempty array of HTTPS evidence links |
| `minimum_safe_version` | Exact minimum release version for this plugin ID |

Catalogs use the same strict JSON, size, list and nesting bounds as manifests.
A repeated ID/version, manifest digest or artifact digest is refused. All
records for one plugin ID must agree on its publisher, publisher/key ID and
minimum safe version; a release below that version or
matching any revocation is refused. The supplied digest-to-manifest-byte map
must match the catalog exactly. Semantically equivalent JSON with different
whitespace does not match a pin. `verify_artifact_bytes` compares exact bytes
and SHA-256 with the authenticated manifest's artifact descriptor. It performs
no I/O. Future download and cache readers must bound input while reading and
repeat identity checks at each boundary.

## Offline staging

`plugin_staging.stage_plugin` is an isolated inspection helper with no runtime
callers. It takes a catalog-validated manifest and an ordered inventory
reviewed with the integration. Never derive this inventory from the incoming
archive. Each `ReviewedFile` specifies path, byte count, SHA-256 and mode.
No inventory or real release ships. The v1 JSON schemas stay unchanged.

This offline profile treats the bundle as a detached manifest plus a gzip
compressed tar payload. The detached bytes must exactly match the reviewed
manifest. Keeping them outside the payload avoids having the manifest hash
an archive containing its own digest. Every call checks the payload size
and digest before decompression, including when reusing cached bytes.

Only canonical USTAR regular files in inventory order are accepted. Use
Python `tarfile.TarInfo(path)` defaults with only size and mode set, zero
padding and the standard 10,240-byte record boundary. The entrypoint mode
is 0755 and all others are 0644. Directories are implicit. Paths use the
entrypoint grammar with at most eight components and 100 ASCII bytes total.
The reviewed counts and sizes bound the entire extraction, including exact
header and padding lengths. No archive-supplied names or modes are applied.

Callers supply a trusted local scratch parent. Only a complete, verified
tree is yielded, inside a private temporary directory with files set to
0400. Context exit removes it, including on ordinary exceptions. Abrupt
process death, durable recovery, disk reserve admission, downloads and
panel staging remain outside this offline helper. Nothing is executed.

## Protected-core guard

`guard_protected_core` is a pure function over a parsed manifest and compiled-in
firmware topology. `UnitTopology` records canonical unit identity, aliases,
dependencies and canonical resolved paths. They come from reviewed firmware
qualification, never manifest/catalog claims. A qualified profile must supply
all external-supervisor edges and resolve filesystem links before constructing
these records. This slice does not discover a real panel topology.
Paths describe mutation scope, not every runtime file a service reads or
executes. The vendor UI tree `/data/switch-ui` is immutable to plugins; an
independently qualified UI unit stop can still use reviewed unit/config paths
without altering or staging the vendor executable. The verified mandatory
`gangbox_peripherals` and `faceplate_peripheral` process names are protected;
test wrappers using service suffixes do not claim such stock units exist.

Topology edges are either untyped `dependencies` or typed `UnitEdge(kind, unit)`
records. A typed edge is recorded once, on the unit that declares the systemd
property, with kind `requires`, `requisite`, `wants`, `binds_to`, `part_of`,
`upholds`, `after`, `before`, `conflicts`, `propagates_stop_to`, `on_success`,
`on_failure` or `triggers`. Unknown kinds, unknown targets, reverse-form
properties such as `required_by`, self-edges and cycles over all edges fail
closed.

The guard checks each replacement's identity and symbolic target, and also
protects every target of every edge from a protected core node, typed or not,
including ordering. It then computes the replacement's stop impact: the
target, units reached through its untyped dependencies or its `conflicts`,
`propagates_stop_to`, `on_success`, `on_failure` and `triggers` edges, and
units whose untyped dependencies or `requires`, `requisite`, `binds_to`,
`part_of` or `conflicts` edges name an affected unit, repeated until closed.
Every affected unit must use the replacement grammar and be outside the
protected closure. Typed prerequisites and ordering of the target itself, such
as default `basic.target` dependencies shared with the bus, do not widen the
impact because stopping, disabling or masking a unit does not stop them, and
need not use the replacement grammar. Untyped dependencies remain conservative,
so a profile that has not typed its edges still refuses shared prerequisites.

Each affected unit may own only its own configuration: its unit file, its
`.d` directory and single-level `*.conf` drop-ins, and its own links inside
another unit's `.wants`, `.requires` or `.upholds` directory, beneath the
persistent or runtime unit directories. Generator and transient output,
manager configuration such as `system.conf` and `system.conf.d`, generators,
presets, `/var/run` aliases, template files, other units' namespaces and
non-unit adapter configuration are refused. The deny rules below still apply. Protected bus/supervisor/process, bridge, helper/rescue and
watchdog names cannot be overridden by a replacement allowlist. Unit templates
and instances are compared by base name. Unit files and drop-ins, bus/firmware
paths, bridge state/runtime paths and recovery paths are protected, including
parent paths that would contain them and both `/run` and `/var/run` forms.
Double-leading-slash paths are refused. Owning a whole systemd unit search,
control, transient or generator directory is refused; an independently qualified
optional child unit file remains eligible. Canonical custom paths attached to
protected firmware-profile units also protect overlapping paths and their
prerequisites.
Shared unit-type drop-ins and hyphen-prefix drop-ins affecting the protected
bus/bridge/watchdog families are protected too; an independently qualified
optional unit's own drop-in is not a shared core override.
Every canonical name, alias and prerequisite discovered in the protected
closure also protects its unit configuration namespace, even when the profile
does not list the corresponding unit-file paths. This includes template and
instance families, applicable hyphen-prefix drop-ins, and `.d`, `.wants`,
`.requires` and `.upholds` directories. Owners of those namespaces enter the
protected closure before their prerequisites are considered, until it stops
growing. Symbolic replacement targets use the same protected names.
Configuration recognition covers all eleven systemd unit suffixes: `service`,
`socket`, `device`, `mount`, `automount`, `swap`, `target`, `path`, `timer`,
`slice` and `scope`. It is independent of replacement name syntax, so a
protected topology name containing `:` also protects its configuration paths.
Discovered canonical identities and aliases also join the closure when they
match protected template/instance families, before their prerequisites are
expanded. An unrelated template instance is not protected by that rule.
No replacement path beneath `/var/brilliant-mqtt` is permitted in this slice;
future plugin-owned release storage is not a stock replacement target.

Metadata checks alone do not qualify local recovery, firmware compatibility,
resource enforcement, runtime isolation or stock handback. An adapter must
independently prove those properties before a release can be approved.
