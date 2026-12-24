"""Per-panel component registry: id -> present/install/remove over panel_ops.

Keeps each component's existing panel_ops recipes; this is only the selection +
orchestration seam the config flow / reconfigure / manager drive. New component =
one REGISTRY row (+ its panel_ops recipes).
"""

from __future__ import annotations

import ssl
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from homeassistant.core import HomeAssistant

from . import manager as _mgr
from . import panel_ops
from .const import (
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_HA_MIRROR,
    COMPONENT_HUE_CA,
    COMPONENT_VOICE,
    COMPONENT_WIFI_WATCHDOG,
    CONF_COMPONENTS,
    CONF_HA_CONTROL_ENABLED,
    CONF_HOT_POLL_SECONDS,
    CONF_HUE_CA_CERT,
    CONF_MESH_PRIORITY,
    CONF_MQTT_HOST,
    CONF_MQTT_PASSWORD,
    CONF_MQTT_PORT,
    CONF_MQTT_TLS_CA,
    CONF_MQTT_TLS_ENABLED,
    CONF_MQTT_USERNAME,
    CONF_PANEL,
    CONF_RESYNC_SECONDS,
    CONF_VOICE_HA_HOST,
    CONF_VOICE_WAKE_WORD,
    DEFAULT_HA_CONTROL_ENABLED,
    DEFAULT_VOICE_WAKE_WORD,
    VOICE_PAYLOAD_VERSION,
    panel_device_name,
)
from .panel_ops import PanelOpError
from .shell import PanelShell
from .voice_payload import async_fetch_voice_payload


@dataclass(frozen=True)
class Component:
    id: str
    label: str
    locked: bool
    default_enabled: bool
    present: Callable[[PanelShell], Awaitable[bool]]
    install: Callable[[HomeAssistant, PanelShell, Mapping[str, Any]], Awaitable[None]]
    remove: Callable[[PanelShell], Awaitable[None]]
    deprecated: bool = False


async def _bridge_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_panel(shell)).payload_present


def _validated_mqtt_tls(data: Mapping[str, Any]) -> tuple[bool, bytes | None]:
    """Return strict TLS inputs before any panel-side mutation is attempted."""
    tls_enabled = data.get(CONF_MQTT_TLS_ENABLED, False)
    if type(tls_enabled) is not bool:
        raise ValueError("invalid_mqtt_tls_configuration")

    ca_pem = data.get(CONF_MQTT_TLS_CA)
    if ca_pem is None:
        return tls_enabled, None
    if (
        not isinstance(ca_pem, str)
        or not ca_pem
        or not tls_enabled
        or "PRIVATE KEY" in ca_pem.upper()
    ):
        raise ValueError("invalid_mqtt_tls_configuration")

    try:
        ssl.create_default_context(cadata=ca_pem)
    except (ssl.SSLError, ValueError):
        raise ValueError("invalid_mqtt_tls_configuration") from None
    return tls_enabled, ca_pem.encode()


async def _bridge_install(hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]) -> None:
    mqtt_tls_enabled, mqtt_tls_ca = _validated_mqtt_tls(data)
    payload_dir = _mgr._payload_dir()
    unit = await hass.async_add_executor_job((payload_dir / "brilliant-mqtt.service").read_text)
    version = (await hass.async_add_executor_job((payload_dir / "VERSION").read_text)).strip()
    async with panel_ops.release_transaction(
        shell,
        str(payload_dir),
        panel=data[CONF_PANEL],
        code_policy=await _mgr.async_core_code_policy(hass, shell, data[CONF_PANEL]),
    ) as admission:
        if admission.noop:
            return
        mqtt_tls_ca_file = (
            await panel_ops.stage_mqtt_ca(shell, mqtt_tls_ca) if mqtt_tls_ca is not None else None
        )
        env = panel_ops.render_env(
            panel=data[CONF_PANEL],
            mesh_priority=data[CONF_MESH_PRIORITY],
            mqtt_host=data[CONF_MQTT_HOST],
            mqtt_port=data[CONF_MQTT_PORT],
            mqtt_username=data[CONF_MQTT_USERNAME],
            mqtt_password=data[CONF_MQTT_PASSWORD],
            scene_bridge_enabled=data.get(CONF_HA_CONTROL_ENABLED, DEFAULT_HA_CONTROL_ENABLED)
            is True,
            mqtt_tls_enabled=mqtt_tls_enabled,
            mqtt_tls_ca_file=mqtt_tls_ca_file,
            hot_poll_seconds=data.get(CONF_HOT_POLL_SECONDS),
            resync_seconds=data.get(CONF_RESYNC_SECONDS),
        )
        await panel_ops.async_assert_no_mqtt_tls_downgrade(shell, env)
        await panel_ops.deploy_payload(shell, str(payload_dir), version)
        await panel_ops.ensure_configs(shell, unit, env)
        await panel_ops.enable_now(shell)


async def _voice_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_voice(shell)).payload_present


async def _voice_install(hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]) -> None:
    tarball = await async_fetch_voice_payload(hass)
    env = panel_ops.render_voice_env(
        panel=data[CONF_PANEL],
        name=panel_device_name(data[CONF_PANEL]),
        api_port=6053,
        wake_word=data.get(CONF_VOICE_WAKE_WORD, DEFAULT_VOICE_WAKE_WORD),
        ha_host=data.get(CONF_VOICE_HA_HOST, ""),
        enable_aec=False,
    )
    await panel_ops.deploy_voice_payload(shell, tarball, VOICE_PAYLOAD_VERSION)
    await panel_ops.ensure_voice_config(shell, env)
    await panel_ops.enable_voice(shell)


async def _wd_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_wifi_watchdog(shell)).payload_present


async def _install_watchdog(
    hass: HomeAssistant,
    shell: PanelShell,
    *,
    service_filename: str,
    payload_subdir: str,
    deploy: Callable[[PanelShell, str, str], Awaitable[bool]],
    ensure_unit: Callable[[PanelShell, str], Awaitable[None]],
    enable: Callable[[PanelShell], Awaitable[None]],
    panel: str | None,
) -> None:
    """Deploy and enable one watchdog from the bundled payload (stamped with its version).

    Enablement only bootstraps absent code: it never replaces installed code with
    the bundled release, and installs nothing while a rollback baseline is
    retained (#220). Upgrades go through the canaried update path.
    """
    payload_dir = _mgr._payload_dir()
    unit = await hass.async_add_executor_job((payload_dir / service_filename).read_text)
    version = (await hass.async_add_executor_job((payload_dir / "VERSION").read_text)).strip()
    async with panel_ops.release_transaction(
        shell,
        str(payload_dir),
        panel="connected-panel",
        components=(payload_subdir,),
        code_policy=await _mgr.async_core_code_policy(hass, shell, panel),
    ) as admission:
        # A release can hold matching code for a watchdog that has no unit yet.
        if not admission.noop:
            await deploy(shell, str(payload_dir / payload_subdir), version)
        await ensure_unit(shell, unit)
        await enable(shell)


async def _wd_install(hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]) -> None:
    await _install_watchdog(
        hass,
        shell,
        service_filename="brilliant-wifi-watchdog.service",
        payload_subdir="wifi_watchdog",
        deploy=panel_ops.deploy_wifi_watchdog,
        ensure_unit=panel_ops.ensure_wifi_watchdog_unit,
        enable=panel_ops.enable_wifi_watchdog,
        panel=data.get(CONF_PANEL),
    )


async def _bus_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_bus_watchdog(shell)).payload_present


async def _bus_install(hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]) -> None:
    await _install_watchdog(
        hass,
        shell,
        service_filename="brilliant-bus-watchdog.service",
        payload_subdir="bus_watchdog",
        deploy=panel_ops.deploy_bus_watchdog,
        ensure_unit=panel_ops.ensure_bus_watchdog_unit,
        enable=panel_ops.enable_bus_watchdog,
        panel=data.get(CONF_PANEL),
    )


async def _hue_ca_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_hue_ca(shell)).payload_present


async def _hue_ca_install(hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]) -> None:
    ca_pem = str(data.get(CONF_HUE_CA_CERT, "")).strip()
    if not ca_pem:
        raise PanelOpError("Hue CA recovery needs the diyHue CA certificate (PEM)")
    payload_dir = _mgr._payload_dir()
    service = await hass.async_add_executor_job(
        (payload_dir / "brilliant-hue-ca.service").read_text
    )
    timer = await hass.async_add_executor_job((payload_dir / "brilliant-hue-ca.timer").read_text)
    await panel_ops.deploy_hue_ca(shell, str(payload_dir / "hue_ca"), ca_pem)
    await panel_ops.ensure_hue_ca_units(shell, service, timer)
    await panel_ops.enable_hue_ca(shell)


async def _hamirror_present(shell: PanelShell) -> bool:
    return (await panel_ops.inspect_ha_mirror(shell)).payload_present


async def _hamirror_install(
    hass: HomeAssistant, shell: PanelShell, data: Mapping[str, Any]
) -> None:
    del hass, shell, data
    raise PanelOpError("HA mirror is deprecated and cannot be installed")


REGISTRY: dict[str, Component] = {
    COMPONENT_BRIDGE: Component(
        id=COMPONENT_BRIDGE,
        label="MQTT bridge",
        locked=True,
        default_enabled=True,
        present=_bridge_present,
        install=_bridge_install,
        remove=panel_ops.uninstall,
    ),
    COMPONENT_VOICE: Component(
        id=COMPONENT_VOICE,
        label="Voice satellite",
        locked=False,
        default_enabled=False,
        present=_voice_present,
        install=_voice_install,
        remove=panel_ops.uninstall_voice,
    ),
    COMPONENT_WIFI_WATCHDOG: Component(
        id=COMPONENT_WIFI_WATCHDOG,
        label="Wi-Fi watchdog",
        locked=False,
        default_enabled=True,
        present=_wd_present,
        install=_wd_install,
        remove=panel_ops.uninstall_wifi_watchdog,
    ),
    COMPONENT_BUS_WATCHDOG: Component(
        id=COMPONENT_BUS_WATCHDOG,
        label="Bus watchdog",
        locked=False,
        default_enabled=True,
        present=_bus_present,
        install=_bus_install,
        remove=panel_ops.uninstall_bus_watchdog,
    ),
    COMPONENT_HA_MIRROR: Component(
        id=COMPONENT_HA_MIRROR,
        label="HA mirror",
        locked=False,
        default_enabled=False,
        present=_hamirror_present,
        install=_hamirror_install,
        remove=panel_ops.uninstall_ha_mirror,
        deprecated=True,
    ),
    COMPONENT_HUE_CA: Component(
        id=COMPONENT_HUE_CA,
        label="Hue CA recovery",
        locked=False,
        default_enabled=False,
        present=_hue_ca_present,
        install=_hue_ca_install,
        remove=panel_ops.uninstall_hue_ca,
    ),
}


def optional() -> list[Component]:
    """Non-locked components in stable display order."""
    return [c for c in REGISTRY.values() if not c.locked and not c.deprecated]


def default_components() -> dict[str, bool]:
    return {
        c.id: (True if c.locked else c.default_enabled)
        for c in REGISTRY.values()
        if not c.deprecated
    }


def selected_ids(entry_data: Mapping[str, Any]) -> list[str]:
    chosen = dict(entry_data.get(CONF_COMPONENTS, {}))
    return [
        c.id
        for c in REGISTRY.values()
        if not c.deprecated and (c.locked or chosen.get(c.id, False))
    ]


def selected_core_ids(entry_data: Mapping[str, Any]) -> tuple[str, ...]:
    """Return only fleet core components in the release contract's fixed order."""
    selected = set(selected_ids(entry_data))
    return tuple(
        component_id
        for component_id in (
            COMPONENT_BRIDGE,
            COMPONENT_WIFI_WATCHDOG,
            COMPONENT_BUS_WATCHDOG,
        )
        if component_id in selected
    )
