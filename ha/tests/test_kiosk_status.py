"""An explicit kiosk status check must have no effect on the panel or broker."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import pytest
import voluptuous as vol
from homeassistant.auth.models import User
from homeassistant.components import mqtt
from homeassistant.core import Context, HomeAssistant, ServiceResponse
from homeassistant.exceptions import HomeAssistantError, Unauthorized
from homeassistant.setup import async_setup_component
from pytest_homeassistant_custom_component.common import async_fire_mqtt_message
from pytest_homeassistant_custom_component.typing import MqttMockHAClient

from custom_components.brilliant_mqtt.const import DOMAIN

pytestmark = pytest.mark.allow_lingering_timers

_NODE = "brilliant_0123456789ab"
_BASE = f"brilliant_kiosk/{_NODE}"
_SCREEN = {
    "display_state": "photos",
    "backlight": "11",
    "screensaver": "ON",
    "night_mode": "OFF",
    "motion_wake": "OFF",
    "smart_dim": "ON",
}


async def _check(hass: HomeAssistant, node: str = _NODE) -> ServiceResponse:
    return await hass.services.async_call(
        DOMAIN, "kiosk_status", {"node": node}, blocking=True, return_response=True
    )


async def _start_check(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient
) -> asyncio.Task[ServiceResponse]:
    ready = asyncio.Event()
    subscribe = mqtt.async_subscribe

    async def observe(*args: Any, **kwargs: Any) -> Callable[[], None]:
        unsubscribe = await subscribe(*args, **kwargs)
        if mqtt_mock.is_active_subscription(f"{_BASE}/smart_dim"):
            ready.set()
        return unsubscribe

    with patch.object(mqtt, "async_subscribe", observe):
        task = asyncio.create_task(_check(hass))
        async with asyncio.timeout(1):
            await ready.wait()
    return task


async def test_opt_in_one_node_only(hass: HomeAssistant, mqtt_mock: MqttMockHAClient) -> None:
    with (
        patch.object(mqtt, "async_subscribe", wraps=mqtt.async_subscribe) as subscribe,
        patch.object(mqtt, "async_publish") as publish,
    ):
        assert await async_setup_component(hass, DOMAIN, {})
        subscribe.assert_not_called()
        for node in ("", "office", "brilliant_abcdefghijk+", _NODE + "/#", _NODE + "\n"):
            with pytest.raises(vol.Invalid):
                await _check(hass, node)
        subscribe.assert_not_called()
        task = await _start_check(hass, mqtt_mock)
        expected = {"kiosk_state": "active", "availability": "online", **_SCREEN}
        assert {call.args[1] for call in subscribe.call_args_list} == {
            f"{_BASE}/{key}" for key in expected
        }
        for key, value in expected.items():
            async_fire_mqtt_message(hass, f"{_BASE}/{key}", value, retain=True)
        async_fire_mqtt_message(
            hass, "brilliant_kiosk/brilliant_000000000000/kiosk_state", "failed"
        )
        assert await task == {
            "kiosk_state": "active",
            "availability": "online",
            "screen": {**_SCREEN, "backlight": 11},
        }
        publish.assert_not_called()
        assert not mqtt_mock.is_active_subscription(f"{_BASE}/kiosk_state")


@pytest.mark.parametrize(
    ("state", "availability"),
    [
        ("active", "offline"),
        ("failed", "online"),
        ("disabled", "offline"),
        ("not_installed", "offline"),
        (None, None),
    ],
)
async def test_no_stale_screen_after_handback_or_missing_reports(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient, state: str | None, availability: str | None
) -> None:
    assert await async_setup_component(hass, DOMAIN, {})
    with patch("custom_components.brilliant_mqtt.kiosk_status._WINDOW_SECONDS", 0.05):
        task = await _start_check(hass, mqtt_mock)
        if state and availability:
            async_fire_mqtt_message(hass, f"{_BASE}/display_state", "awake", retain=True)
            async_fire_mqtt_message(hass, f"{_BASE}/kiosk_state", state, retain=True)
            async_fire_mqtt_message(hass, f"{_BASE}/availability", availability, retain=True)
        assert await task == {"kiosk_state": state, "availability": availability, "screen": None}
        assert not mqtt_mock.is_active_subscription(f"{_BASE}/availability")


async def test_partial_subscription_cleanup(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient
) -> None:
    assert await async_setup_component(hass, DOMAIN, {})
    for failure in (HomeAssistantError(), asyncio.CancelledError()):
        unsubscribe = Mock()
        subscribe = AsyncMock(side_effect=[unsubscribe, failure])
        with patch.object(mqtt, "async_subscribe", subscribe), pytest.raises(type(failure)):
            await _check(hass)
        unsubscribe.assert_called_once_with()


@pytest.mark.parametrize("last", [b"disabled", b"", b"active\n"])
async def test_newer_notice_supersedes_retained_active(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient, last: bytes
) -> None:
    assert await async_setup_component(hass, DOMAIN, {})
    task = await _start_check(hass, mqtt_mock)
    async_fire_mqtt_message(hass, f"{_BASE}/kiosk_state", "active", retain=True)
    async_fire_mqtt_message(hass, f"{_BASE}/kiosk_state", last)
    for key, value in {"availability": "online", **_SCREEN}.items():
        async_fire_mqtt_message(hass, f"{_BASE}/{key}", value, retain=True)
    assert await task == {
        "kiosk_state": "disabled" if last == b"disabled" else None,
        "availability": "online",
        "screen": None,
    }


async def test_malformed_screen_reports_are_never_echoed(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient
) -> None:
    assert await async_setup_component(hass, DOMAIN, {})
    task = await _start_check(hass, mqtt_mock)
    for key, payload in {
        "kiosk_state": b"active",
        "availability": b"online",
        "display_state": b"untrusted text",
        "backlight": b"16",
        "screensaver": b"ON\n",
        "night_mode": b"\xff",
        "motion_wake": b"",
        "smart_dim": b"x" * 65536,
    }.items():
        async_fire_mqtt_message(hass, f"{_BASE}/{key}", payload)
    assert await task == {
        "kiosk_state": "active",
        "availability": "online",
        "screen": dict.fromkeys(_SCREEN),
    }


async def test_cannot_inspect_arbitrary_nodes_as_read_only_user(
    hass: HomeAssistant, mqtt_mock: MqttMockHAClient, hass_read_only_user: User
) -> None:
    assert await async_setup_component(hass, DOMAIN, {})
    with patch.object(mqtt, "async_subscribe") as subscribe, pytest.raises(Unauthorized):
        await hass.services.async_call(
            DOMAIN,
            "kiosk_status",
            {"node": _NODE},
            context=Context(user_id=hass_read_only_user.id),
            blocking=True,
            return_response=True,
        )
    subscribe.assert_not_called()
