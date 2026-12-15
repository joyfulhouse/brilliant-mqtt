# Room dashboard renderer and offscreen client

**Preview only.** A saved assignment is not permission to take the display.
No real replacement profile is approved. No command here opens a device,
stops a service, sends a light command or changes the panel's stock UI.

## Local demonstration

Use a development machine with Python, uv and the Chromium runtime libraries.
From the repository root:

```sh
uv run --no-project --python 3.13 --with playwright==1.66.0 playwright install chromium --only-shell
PYTHONPATH=src uv run --no-project --python 3.13 --with playwright==1.66.0 --with pillow==13.0.0 python -m tools.kiosk_preview
```

The browser stays offline, displays `tools/kiosk_demo.html`, and uses a
360 by 640 CSS viewport at 2x. The production-format client receives full
720 by 1280 BGRA frames in memory. An ARM32 event pipe simulates tapping the
demo lamp, checks the changed pixels and button state, then holds the local
return corner. Success ends with `tap=verified local_return=verified
cleared=verified`. The demo does not use Home Assistant or save screenshots.

Use the separate [room example](../examples/room-dashboard.md) for Lovelace.
In the integration's advanced options, assign a dashboard per physical panel,
for example `/room-panel/office`. Only a path is accepted, not a host, URL,
query string or credential. The renderer configuration contains exactly a
panel slug, a path, `css_width`, `css_height` and `device_scale_factor`.
The fixture is `ha/tests/fixtures/kiosk_renderer_hall.json`. The host must
confirm the expected panel independently of that file. Changing or replacing
the physical panel requires rechecking the binding, not just matching a slug.

## Supervised loopback

On a Linux development host with the Chromium headless shell installed as
above, exercise the whole display stream without an HA account or a panel:

```sh
PYTHONPATH=src uv run --no-project --python 3.13 --with playwright==1.66.0 --with pillow==13.0.0 python -m tools.kiosk_loopback
```

This starts a disposable Chromium child, the integration's `RoomRelay` and
`OfficeDisplay` with three anonymous memory pages and a synthetic event pipe.
It checks that a touch is ignored during simulated probation, that a committed
tap changes pixels and that a corner hold returns locally and releases the
descriptors. Expect `probation=blocked tap=verified local_return=verified
released=verified`. Frame counts vary. This test uses synthetic stock evidence;
it does not run a physical takeover or prove that firmware restoration works.

`tools.kiosk_host.RoomHost` owns one child for one exact `RoomBinding`. A
trusted provider must independently authorize that binding before constructing
the host. The assignment, boot, transaction, generation, release and hardware
identity all have to match. The producer never accepts a browser origin or a
channel supplied by a dashboard. `prepare()` may be called before admission
for attended browser setup on the trusted machine (120 seconds); otherwise
`open` has a 25-second readiness budget. The host renders a private preflight
image and discards it. No pixels leave the worker before the relay has both
streams, rechecks consent and calls `start`. The first draw must complete in
three seconds and the relay must receive its acknowledgement in four.

The host checks the assigned view before and after capture and before input.
Closing the stream, revoking the grant or losing the browser ends this one
worker. The parent must close the host and await `wait_closed()` at shutdown.
An interrupted start is not a grant to launch a replacement. See the
[room handoff contract](plugin-metadata-contract.md#private-room-handoff)
and the independent [stock recovery requirements](kiosk-launcher.md).

### Authenticated host link (offline rehearsal)

From the same Linux environment, with OpenSSL 3 on the path, exercise the
browser-to-relay leg over TLS rather than a direct socketpair:

```sh
PYTHONPATH=src uv run --no-project --python 3.13 --with playwright==1.66.0 --with pillow==13.0.0 python -m tools.kiosk_loopback --authenticated
```

The demo generates two disposable identities in a private temporary directory
and removes the files before starting the handshake. No listener, DNS lookup,
real account, external TLS peer or physical IO is involved. Look for
`transport=mutual-tls-1.3 binding=verified` and the same display verification
as in the plain loopback. The demo is not a certificate provisioning tool.

`custom_components/brilliant_mqtt/room_transport.py` is a standalone Python
3.13+ module packaged with HA. A trusted owner on **each** side supplies one
connected private stream socket, a role-specific TLS context, the expected
peer leaf certificate SHA-256 (lowercase hex over DER), an independently
authorized frozen `RoomBinding`, and a synchronous live-grant check. The
caller owns the socket until construction succeeds. Contexts require TLS 1.3,
peer certificates, no key logging and no session resumption. The client also
checks the fixed certificate name `kiosk-host.invalid`; it is a TLS identity,
not a destination to resolve. Rotate credentials and grant pins out of band.
Use separate keys per role and room, and refuse expired, previously consumed
or withdrawn grants at the provider. Each transport object is one-shot.

Run `await server.serve(host.open)` at the browser owner. On the relay side,
the host opener passed to `FleetManager` can call
`await client.open(binding, RoomStream)`. The panel opener stays separate.
The authenticated peers exchange `BRM1`, complementary role bytes and a
digest of the seven binding fields in order: panel, fingerprint, path,
manifest SHA-256, generation, transaction UUID and boot UUID. Mismatch closes
the link before the browser opener runs. Only after host readiness and the
relay's explicit start does the relay send a fresh challenge. The host echoes
it before forwarding the unchanged BFR1/BIN1 stream. Consent must remain
valid during setup and transfer. Revoke locally with `close()` and await
`wait_closed()`; also drain the host and serving task. Revocation discards
buffered bytes rather than flushing them. The renderer may see EOF instead
of the final local-return input record. The local exit must not wait for the
browser. A closed connection is not proof of display or stock restoration.

This implements only the host leg. No live socket provider, certificate store,
room grant, panel transport or qualified firmware is installed or enabled.
No activity on this link can substitute for the independently authenticated
panel opener, local rescue or explicit session consent.

### Offline SSH stdio rehearsal

With the same Linux and Chromium setup, run the synthetic panel leg from
the repository root. The command takes no arguments.

```sh
PYTHONPATH=src uv run --no-project --python 3.13 --with playwright==1.66.0 --with pillow==13.0.0 --with asyncssh==2.23.1 python -m tools.kiosk_stdio
```

The fixture pairs two local AsyncSSH peers on an unnamed Unix socket pair.
It generates a disposable Ed25519 host key in memory and requires no user
credentials. `open_display` borrows the already authenticated connection,
checks the expected SHA-256 host fingerprint before opening a channel and
requests only the binary `kiosk-offline-v1` subsystem. The fixture supplies
both the expected pin and the synthetic room binding. There is no listener,
endpoint argument, shell command, upload, live provider or activation grant.

Chromium renders the bundled lamp demo through `RoomRelay`. Anonymous pipes
carry frames, input records and synthetic ARM32 touches. The ARMv7 client
loop runs on the development host with a memory-only simulated framebuffer.
The first tap must change the lamp pixel. A two-second corner hold then
returns locally and clears the display. Look for `transport=asyncssh
pin=verified tap=verified local_return=verified cleared=verified`. This
rehearsal provides no evidence of hardware compatibility or stock recovery.

### Office readiness checklist

1. **Allowed without a display handoff:** compare sanitized ABI and unit
   records with both offline launcher images. `abi_match: true` must still
   report `eligible: false`. Keep the stock UI running. A separately authorized
   trusted office run may use anonymous memory and synthetic input to measure
   frame timing, exit, resource use and non-interference. Never infer stock
   restoration from a process that did not stop stock.
2. **Missing software:** no live firmware profile, descriptor broker, real
   rescue guard or authenticated cross-host relay provider ships. The memory
   profile rejects physical devices. Browser preparation cannot authenticate
   the panel. Operator consent alone does not supply these implementations.
3. **Before requesting physical approval:** provide an on-site repair owner,
   a tested independent recovery path, a maintenance window, separate verified
   runtime pins, actual stock inventory and rollback evidence. Qualify exclusive
   display and touch leases, device denial and writer shutdown, offline wired
   controls, service restart policy, resource headroom and OTA recovery. Keep
   the core bus intact. Any unknown or failed proof blocks the handoff.
4. **Before sharing a view:** select the single approved room and hardware
   identity, dedicated least-privilege account and isolated renderer host.
   Supply private, authenticated transport to both ends. Verify the explicit
   view, pins and current-generation recovery ownership before each consent.
   No browser credentials, account state or user input belong in telemetry.

## Standalone renderer

`tools.kiosk_renderer` accepts this file with `--assignment`, the expected
`--panel` and a connected private Unix stream `--fd`. `--demo` renders only
the synthetic page. `--origin` is for an attended, trusted desktop preview
with a sandbox-capable, headed Chromium installation. It requires HTTPS and
local operator confirmation of the assigned dashboard before sharing. Never
send login screens or authentication state to the panel. The client must be
started only after the browser is ready; a broker must not attach a panel to
a stream waiting for operator input. The path check is not access control:
only use a dedicated, least-privilege dashboard account. The desktop mode is
not unattended enrollment or a production network transport.

## Private stream and packaging

The host sends a `!4sQI` header (`BFR1`, increasing sequence, compressed
length) followed by one zlib stream of tightly packed BGRA pixels. A single
frame is at most 4 MiB compressed and exactly 3,686,400 bytes decoded. The
host waits for an acknowledgement before sending another frame. The client
sends `!4sQBHH` records (`BIN1`, displayed sequence, kind, CSS X and Y).
Kinds 0 through 5 are acknowledgement, down, move, up, cancel and local
return. Only single contacts are forwarded. A two-second top-left corner
hold is local. Stale or incomplete input is not evidence of readiness.

```sh
uv run --frozen python -m tools.build_kiosk_client /tmp/kiosk-candidate
```

The result is `brilliant-ha-kiosk-client-0.1.0.tar.gz` and a JSON inventory
for review. These are separate release assets, not part of the HACS ZIP or
panel agent. Only the launcher and client modules ship in this candidate.
Manifest, digest, inventory, firmware profile and exact physical panel must
be reviewed independently before enrollment. The downloaded receipt alone
is not trust. Tests stage the real bundle through the HA registry using
synthetic grants and refuse takeover without restore proof. The client CLI
accepts only a private preview path and optionally a synthetic input pipe,
not a framebuffer or physical touchscreen. The independent recovery worker
is not part of this client or the core bridge.

## Office feasibility evidence, December 12, 2026

The trusted operator exercised `f6420fc` on office ARMv7 using a socketpair,
an in-memory hash-only display, a synthetic input pipe and a sample dashboard
frame encoded by `c679a7c`. All three frames acknowledged after digest checks
in 254, 191 and 172 ms. A synthetic contact at 148/884 mapped to 74/442 CSS
pixels. Local return took 2.196 s, stale-stream exit 5.174 s, and all three
exit paths called display cleanup. Reported peak RSS was 18,736 KiB. No panel
display, touch device, service or persistent storage was changed by this test.
The operator also exercised the complete offscreen path on `3fb4720` with
Home Assistant 20260527.5 Lovelace components, the sample room view, synthetic
states and an operator relay. Five frames reached the in-memory office client.
An injected fan tap triggered the expected mock switch action and changed the
tile pixels. Local return and clear passed; peak RSS was 18,424 KiB. No HA
account, real service call, physical touch or live framebuffer was involved.

These results do not measure user-visible touch latency or physical controls,
and do not qualify later client changes or a production profile.

## Kubernetes hosting option and release gates

The [isolated Kubernetes preview](../../deploy/kiosk-renderer/README.md) runs
only the synthetic one-shot test. It is not the production hosting profile.

Use a separate renderer per panel, with no browser profile or image cache
shared across rooms. A compatible future workload needs a sandboxed browser,
bounded CPU, memory, shared memory and process counts, and a private stream
to a separately authorized relay. Keep the panel connection out of the
browser container. No public listener, shared cluster credentials, automatic
session enrollment or ingress is provided. Restrict browser access to its
assigned HA origin and approved resources. Measure peak CPU, memory, bus
traffic, frame bandwidth and touch latency under actual dashboard workloads
before sizing a fleet. Discard frames on disconnect; do not queue a backlog.

Before any live handoff, independently qualify the relay and frame freshness,
exclusive touchscreen and framebuffer ownership including offsets, a trusted
local exit independent of the browser, offline wired controls, crash recovery
and exact stock restoration. Exercise broker loss, boot and firmware drift.
See [recovery](kiosk_lifecycle.md) and [screen routing](screen_handoff.md).
The preview is not an installer and cannot satisfy these gates.
