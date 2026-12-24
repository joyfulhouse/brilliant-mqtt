# Brilliant i350 / aarch64 panels

**Status: experimental, explicit per-panel opt-in.** brilliant-mqtt is
qualified only on the original armv7l (NXP i.MX6) Brilliant Control. Add panel
offers a default-off consent step for aarch64 panels; without that consent it
still refuses them with `unsupported_architecture`. Other architectures remain
refused. Consent is saved for that physical panel and reused for same-identity
address and credential repair; replacing the panel clears the old consent.
Experimental admission does not establish full i350 qualification. Tracking issue:
[#155](https://github.com/joyfulhouse/brilliant-mqtt/issues/155).

The newer i350 panels report `aarch64` from `uname -m` and run a MediaTek
kernel (`5.15.x-mtk`) with Python 3.10.x. The panel Python version is
compatible. A contributor reported a diagnostic and experimental opt-in pilot
in [#155](https://github.com/joyfulhouse/brilliant-mqtt/issues/155#issuecomment-7065744176)
(see [#281](https://github.com/joyfulhouse/brilliant-mqtt/pull/281)): native
bus-library import and AArch64 ELF evidence, 56 entities with none unavailable,
healthy Wi-Fi and bus watchdogs, and working Hue CA recovery. This is useful
pilot evidence, but OTA survival of `/var` and HA Control remain unverified;
voice was not installed. Full qualification is still pending.

After opt-in, Add panel checks the architecture again at installation. Before
preparing a release, it requires an active `message_bus.service`, a Unix socket
at `/var/run/brilliant/server_socket` and a successful isolated `RPCObserver`
import using the firmware Python. This read-only check never connects to the
bus. If it fails or times out, setup stops with `i350_bus_check_failed`. Let the
panel finish booting and retry. If the error persists, check `message_bus_active`,
`bus_socket_present` and `bus_library_import` in the diagnostic below. The check
does not run during address or credential repair or rollback.

## What is and isn't architecture-bound

| Part | Architecture dependency | i350 status |
|---|---|---|
| Bridge agent payload (`brilliant_mqtt`, vendored `aiomqtt`/`paho-mqtt`) | None. It is pure Python with no native code. | Should load. It still depends on Brilliant's message-bus library on the panel. |
| Brilliant message-bus library (`lib.message_bus_api`, compiled Cython `.so`) | Ships with the firmware and is built for the panel's own architecture | Contributor reports native import and AArch64 ELF evidence. Full schema qualification remains pending (gates 1 and 3). |
| Wi-Fi watchdog last-resort reset (GPIO 2/5 + `sdhci-esdhc-imx` unbind) | i.MX6 only. It copies Brilliant's i.MX6 reset sequence. | Requires the `mmc1` alias target to be bound to the i.MX sdhci driver; otherwise skips unbind and all GPIO writes with a warning. The guarded reboot still runs. The soft reconnect and service-restart rungs need `connmanctl` and `systemctl`. |
| Voice satellite payload | armv7l only (prebuilt armv7hf Python, wheels and libraries) | Upload, configuration, enable and restart refuse other architectures, including repair of an existing payload and wake-word updates. Inspection and removal remain available. |
| Hue CA recovery (`brilliant_hue_ca`) | Hardcoded `python3.10` site-packages path and Hue peripheral paths | Contributor reports working recovery. The diagnostic reports whether each path is present. |

## Run the read-only diagnostic

[`scripts/brilliant-panel/panel_diagnostics.sh`](../../scripts/brilliant-panel/panel_diagnostics.sh)
is a POSIX `sh` script that runs read-only on the panel. It writes nothing,
starts or stops nothing, never connects to the message bus, and never reads
credentials, keys, Wi-Fi configuration or certificate contents. Mount options
are filtered to `ro`/`rw`; network identities and private paths are omitted.
Run it from a workstation checkout of this repo:

```bash
ssh -o NumberOfPasswordPrompts=1 root@<panel-ip> 'sh -s' \
  < scripts/brilliant-panel/panel_diagnostics.sh > i350-diagnostics.txt
```

Review `i350-diagnostics.txt` before you share it. It contains one header line
followed by `key=value` lines:

| Keys | What they show |
|---|---|
| `timeout_present`, `timeout_version`, `timeout_mode` | Which `timeout` flavour bounds the probes (`plain`, `busybox_t` or `unbounded`) |
| `machine`, `kernel_release` | `uname -m` / `uname -r` |
| `panel_python_present`, `panel_python_version` | The firmware Python at `/data/switch-embedded/env/bin/python3` |
| `release_tag` | The firmware `release_tag` from `/etc/release_info.json` |
| `site_packages_dir` | The active firmware interpreter's site-packages directory, found with isolated `python3 -I -B` using `sysconfig` and `sys.path`; `missing` if absent, `unknown` if ambiguous or the probe fails. Inactive version directories are ignored. |
| `bus_library_import` | Whether `RPCObserver` imports (`ok`, `failed: exit …`, `failed: timed out`). Failures report only the exit status and, when recognized, the exception type, not the message or traceback. The isolated `python3 -I -B` import never connects and is bounded at 20 s unless `timeout_mode=unbounded`. |
| `bus_library_so_count`, `bus_library_elf_sample`, `bus_library_elf_class`, `bus_library_elf_machine`, `bus_library_elf_arch` | Count of `.so` files under `lib/` (`unknown` without `find`) and a sample relative to site-packages: the first `lib/message_bus_api/*.so`, else the first `.so` under `lib/`. Class/machine `2`/`183` = AArch64, `1`/`40` = 32-bit ARM. Missing `od`, a short ELF header, or unsupported byte order yields `unknown`. |
| `bus_socket_present` | Whether `/var/run/brilliant/server_socket` is a Unix socket (`-S`); no connection is made |
| `message_bus_enabled`, `message_bus_active` | `systemctl is-enabled` / `is-active message_bus.service` |
| `var_mount_*`, `data_mount_*`, `var_free_kib`, `data_free_kib` | Filesystem type and allowlisted access mode (`ro`/`rw`, or `unknown`) for `/var` and `/data` (the last entry for each path in `/proc/mounts`), and free space. Other options, including network addresses and private paths, are omitted. |
| `wlan0_present`, `iw_present`, `connmanctl_present` | Wi-Fi interface and tool presence. The tools are looked up only, never run. |
| `mmc_drivers`, `imx_sdhci_driver_present` | The SD/MMC host drivers registered on the panel, and whether the i.MX driver that the watchdog reset targets is present |
| `mem_total_kib`, `cpu_count` | Memory and CPU count |
| `hue_site_packages_present`, `hue_peripherals_ini_present`, `hue_ca_bundle_present` | Whether the Hue CA recovery paths exist (presence only) |

## Pre-release check on the existing fleet

**Recorded result:** the operator's read-only check on the designated armv7
pilot passed on 2026-12-02. The `mmc1` alias resolved to the expected controller,
which was bound to `sdhci-esdhc-imx` in both directions. Owners of armv7 panels
don't need to repeat it before installing. On a panel where the binding can't
be confirmed, the Wi-Fi watchdog skips the GPIO reset and only reboots. The
rest of this section describes the original gate and how to repeat the check.

The Wi-Fi watchdog requires positive controller binding before its GPIO/usdhc
reset. A registered `/sys/bus/platform/drivers/sdhci-esdhc-imx` directory alone
is insufficient. Before installing the changed agent/watchdog on any armv7
panel, including the pilot or a first-time Add panel, confirm on the designated armv7
pilot that the NUL-terminated device-tree `aliases/mmc1` path resolves to the
expected controller (for example, `usdhc@02194000` becomes `2194000.mmc`), that
the driver's controller symlink resolves to an existing device, and that the
device's `driver` link resolves back to `sdhci-esdhc-imx`. The diagnostic's
`imx_sdhci_driver_present=1` reports registration only. Missing alias or binding
evidence downgrades the last rung to reboot-only; live pilot confirmation
remains required before agent installation. A non-latest integration prerelease
may be published and installed for HA-side recovery without replacing existing
panel code. That does not authorize agent installation: complete this read-only
check before continuing Add panel to installation or running Update/redeploy.

## Qualification gates

Record the panel firmware tag and integration/agent versions for each result
on the designated i350. Distinguish **not tested** from **passed**. Neither
the armv7l office pilot nor a synthetic diagnostic qualifies aarch64. The
experimental opt-in does not waive these gates:

1. **Diagnostic passes.** The diagnostic reports `bus_library_import=ok`, an
   AArch64 bus library, a present bus socket, an enabled and active
   `message_bus.service`, an rw mount reported for `/var` with enough free space, and a
   `release_tag` that matches the integration's firmware pattern
   (`_FIRMWARE_VERSION` in `custom_components/brilliant_mqtt/panel_inspection.py`,
   currently `^v[0-9]+(?:\.[0-9]+){3}$`). Check the sample path as well as
   the architecture. A fallback `.so` outside `lib/message_bus_api` does not
   establish the bus library's architecture. Even a matching header does not
   prove that the sampled file was loaded or that the bus schema matches.
2. **`/var` survives OTA.** A file placed in `/var` is still there after a
   firmware update on the pilot. The bridge, its units and its rollback
   baselines all live in `/var`. Record the before/after firmware tags and
   whether the same marker, units and baseline survived. An `rw` mount or
   a reboot on unchanged firmware is not OTA evidence. See
   [`/var` persistence](var-persistence.md).
3. **The bus schema matches.** A read-only bus-schema dump (device and variable
   names, types and ranges) matches what the bridge maps. See
   [PoC findings](../reference/poc-findings.md) and the
   [message-bus API](../reference/message-bus-api.md).
4. **Designated-panel pilot.** On the pilot, verify discovery, telemetry,
   commands, LWT, the stale-stream watchdog, the systemd resource caps, the
   Wi-Fi and bus watchdogs, and rollback. Record HA Control separately;
   core discovery with HA Control off does not verify it. Voice remains
   armv7l-only. Have the rollback paths ready before
   you start:
   [INSTALL.md → Uninstall / rollback](../../INSTALL.md#uninstall--rollback),
   [deployment → Rollback](../reference/deployment.md#rollback) and
   [canary rollback](../canary-rollback.md).
5. **Only then qualify `aarch64`** in `_QUALIFIED_ARCHITECTURES`, with tests and a
   CHANGELOG entry that names the qualified hardware and firmware.
