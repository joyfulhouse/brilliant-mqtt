# Offline kiosk renderer preview

This one-shot Job exercises synthetic HTML, headless Chromium, an in-memory
screen and simulated touch input. It does **not** host a real dashboard or
talk to Home Assistant, a broker, a panel or the Kubernetes API. There is no
listener, Service, token, device mount or stock UI handoff. Do not provide
credentials, a dashboard URL, browser state or untrusted content.

## Local validation

Run from the repository root. The manifest checks use local Kubernetes 1.33
schemas, not a cluster. The first dependency resolution requires package
access; use `uv run --offline` once the dependencies are cached.

```sh
uv run --no-project --python 3.13 --with PyYAML==6.0.4 --with kubernetes-validate==1.37.0 deploy/kiosk-renderer/test_preview.py
```

Build from the **combined checkout** containing `tools/kiosk_preview.py`,
`tools/kiosk_renderer.py`, `tools/kiosk_demo.html`, `tools/__init__.py` and
`src/brilliant_kiosk_client/*.py`. The hosting-only branch is not sufficient.
The Dockerfile-specific ignore file limits the BuildKit context to these inputs.
Dependency and Chromium installation need network access at build time only.
The final non-root build check runs with networking disabled.

```sh
docker build -f deploy/kiosk-renderer/Dockerfile -t brilliant-kiosk-preview:offline .
docker run --rm --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
  --tmpfs /tmp:rw,nosuid,nodev,size=256m,mode=1777 --shm-size=128m \
  --memory=1g --cpus=2 brilliant-kiosk-preview:offline
```

The entrypoint is `PYTHONPATH=src python -m tools.kiosk_preview` from `/app`.
Success means exit zero, two frame reports (3,686,400 BGRA bytes each) and
`frames=N tap=verified local_return=verified cleared=verified`. Frame counts
and hashes are not portable golden values. No pixels or input streams are saved.

## Nonproduction Kubernetes option

1. Use a disposable Linux test environment with enforced ingress **and**
   egress policies and node-level isolation from external networks, node
   services and metadata endpoints. Do not rely on NetworkPolicy alone.
   No injected sidecars, credentials or additional allow policies are permitted.
2. Preload the locally reviewed image on eligible nodes under the exact local
   tag above. `imagePullPolicy: Never` is intentional. Do not push the image.
3. Provision `isolation.yaml` first in a new dedicated namespace. Verify
   restricted admission and deny-all enforcement before submitting `job.yaml`.
   If those conditions cannot be verified, use the local offline preview only.
4. Expect a single attempt with a 90-second deadline. Inspect the synthetic
   log before the ten-minute cleanup TTL. Remove the disposable namespace
   after the test. Do not grant extra privileges if startup fails.

The workload runs as UID/GID 10001 with the default runtime seccomp profile,
all capabilities dropped, a read-only root, and bounded memory-backed scratch
directories. The browser uses a local page in offline mode; this is not a
security boundary for arbitrary web content or a production hosting profile.
