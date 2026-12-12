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
