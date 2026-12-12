"""One-shot, read-only HA Kiosk MQTT reports (upstream v1.7.2 section 0.11)."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack

import voluptuous as vol
from homeassistant.components import mqtt
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
    callback,
)
from homeassistant.helpers.service import async_register_admin_service

from .const import DOMAIN

_WINDOW_SECONDS = 3.0
_SWITCH: dict[bytes, str | int] = {b"ON": "ON", b"OFF": "OFF"}
_SCREEN: dict[str, dict[bytes, str | int]] = {
    "display_state": {s.encode(): s for s in ("awake", "photos", "dim", "asleep", "unknown")},
    "backlight": {str(n).encode(): n for n in range(16)},
    "screensaver": _SWITCH,
    "night_mode": _SWITCH,
    "motion_wake": _SWITCH,
    "smart_dim": _SWITCH,
}
_REPORTS: dict[str, dict[bytes, str | int]] = {
    "kiosk_state": {s.encode(): s for s in ("active", "disabled", "not_installed", "failed")},
    "availability": {b"online": "online", b"offline": "offline"},
    **_SCREEN,
}


@callback
def async_register_kiosk_status(hass: HomeAssistant) -> None:
    """The upstream node is supplied by the operator, outside HA device targeting."""
    async_register_admin_service(
        hass,
        DOMAIN,
        "kiosk_status",
        _async_kiosk_status,
        schema=vol.Schema(
            {vol.Required("node"): vol.All(str, vol.Match(r"^brilliant_[A-Za-z0-9_-]{12}\Z"))}
        ),
        supports_response=SupportsResponse.ONLY,
    )


async def _async_kiosk_status(call: ServiceCall) -> ServiceResponse:
    """Collect allowlisted values only. Retained reports cannot grant ownership."""
    base = f"brilliant_kiosk/{call.data['node']}"
    topics = {f"{base}/{key}": key for key in _REPORTS}
    reports: dict[str, str | int | None] = {}
    complete = asyncio.Event()

    @callback
    def collect(message: mqtt.ReceiveMessage) -> None:
        key = topics.get(message.topic)
        if key is None:
            return
        raw = message.payload
        # HA may share a decoded message with another subscriber on the same topic.
        if isinstance(raw, str) and len(raw) <= 16 and raw.isascii():
            raw = raw.encode()
        reports[key] = _REPORTS[key].get(raw) if isinstance(raw, bytes) and len(raw) <= 16 else None
        if len(reports) == len(topics):
            complete.set()

    with ExitStack() as subscriptions:
        try:
            async with asyncio.timeout(_WINDOW_SECONDS):
                for topic in topics:
                    subscriptions.callback(
                        await mqtt.async_subscribe(call.hass, topic, collect, encoding=None)
                    )
                await complete.wait()
        except TimeoutError:
            pass  # Missing reports stay unknown, including after a broker outage.

    # Upstream may leave retained screen settings behind after disable/uninstall.
    state = reports.get("kiosk_state")
    availability = reports.get("availability")
    screen: ServiceResponse = None
    if state == "active" and availability == "online":
        screen = {key: reports.get(key) for key in _SCREEN}
    return {"kiosk_state": state, "availability": availability, "screen": screen}
