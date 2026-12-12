"""Optional, panel-local screen routes. Only a trusted helper can grant ownership."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Literal, cast

from brilliant_mqtt.commands import VarSet, translate_aux
from brilliant_mqtt.discovery import aux_command_topic, config_topic, screen_config, state_topic
from brilliant_mqtt.mapping import (
    SCREEN_VARS,
    EntityDescriptor,
    entities_for,
    payload_fields,
    screen_variable,
)
from brilliant_mqtt.model import BrilliantDevice
from brilliant_mqtt.protocols import BusClient, MqttClient, MqttSessionSignals
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.write_admission import AdmissionTicket, WriteClass

Owner = Literal["stock", "kiosk"]
Observation = Mapping[str, bool | int]


@dataclass(frozen=True)
class ScreenHooks:
    """Local authority injected by a reviewed driver, never by the MQTT reader.

    The helper supplies the saved native inventory and durable generation floor
    even on restart. `send` must enforce the lease at actuation and return only
    after settlement. `lost` synchronously revokes readiness for local recovery.
    """

    baseline: tuple[BrilliantDevice, ...]
    generation_floor: int
    authorized: Callable[[Owner, int], bool]
    send: Callable[[int, str, str], Awaitable[None]]
    lost: Callable[[int], None]


class ScreenHandoff:
    """One broker session. Starts closed and never grants ownership on reconnect."""

    def __init__(
        self,
        hooks: ScreenHooks,
        panel: str,
        bus: BusClient,
        mqtt: MqttClient,
        devices: Mapping[str, BrilliantDevice],
        ledger: RetainedTopicLedger | None,
        clock: Callable[[], float],
        echo: Callable[[str, list[VarSet]], Awaitable[None]],
    ) -> None:
        self._hooks = hooks
        self._panel = panel
        self._bus = bus
        self._mqtt = mqtt
        self._devices = devices
        self._ledger = ledger
        self._clock = clock
        self._echo = echo
        self._generation = hooks.generation_floor
        self._root = f"brilliant/{panel}/plugins/ha_kiosk"
        self._bindings: dict[str, BrilliantDevice] = {}
        self._entities: dict[str, EntityDescriptor] = {}
        for device in hooks.baseline:
            if device.kind not in SCREEN_VARS:
                continue
            pid = device.peripheral_id
            if (
                device.device_id == "ble_mesh"
                or not re.fullmatch(r"[a-zA-Z0-9_-]+", pid)
                or pid in self._bindings
            ):
                raise ValueError("invalid screen binding")
            for entity in entities_for(device, panel):
                if not screen_variable(device, entity.command_var):
                    continue
                key = entity.value_key
                if not key or key in self._entities:
                    raise ValueError("ambiguous screen binding")
                self._entities[key] = entity
                self._bindings[pid] = device
        if not self._entities or type(self._generation) is not int or self._generation < 0:
            raise ValueError("missing screen baseline or generation")
        self._owner: Owner | None = None
        self._connected = True
        self._fenced = False
        self._clean = False
        self._lock = asyncio.Lock()
        self._tickets: dict[AdmissionTicket, asyncio.Event] = {}
        self._sending: set[asyncio.Task[None]] = set()
        self._subscribed: set[str] = set()
        self._commands: dict[str, str] = {}
        self._last_command: dict[str, int] = {}
        self._observed: dict[str, bool | int] = {}
        self._published: dict[str, str] = {}
        self._sw_version: str | None = None
        mqtt.on_message(self._on_message)
        cast(MqttSessionSignals, mqtt).on_connection_lost(self.connection_lost)

    def _revoke(self) -> None:
        self._owner = None
        self._commands.clear()
        self._observed.clear()
        self._clean = False
        for ticket in list(self._tickets):
            ticket.cancel_waiting()

    def connection_lost(self) -> None:
        if self._connected:
            self._connected = False
            self._revoke()
            self._hooks.lost(self._generation)

    def _authorized(self, owner: Owner, generation: int) -> bool:
        if not self._connected or generation != self._generation:
            return False
        try:
            return self._hooks.authorized(owner, generation) is True
        except Exception:
            return False

    @property
    def owner(self) -> Owner | None:
        if self._owner and not self._authorized(self._owner, self._generation):
            self._revoke()
        return self._owner

    def _matches(self, device: BrilliantDevice) -> bool:
        saved = self._bindings.get(device.peripheral_id)
        return (
            saved is not None and saved.device_id == device.device_id and saved.kind == device.kind
        )

    def allows(self, device: BrilliantDevice, variable: str) -> bool:
        return (
            self.owner == "stock"
            and self._matches(device)
            and any(
                entity.peripheral_id == device.peripheral_id and entity.command_var == variable
                for entity in self._entities.values()
            )
        )

    async def write_native(
        self, device: BrilliantDevice, sets: list[VarSet], write_class: WriteClass
    ) -> bool:
        """Track actual adapter settlement, including cancelled or timed-out waiters."""
        screen = [item for item in sets if screen_variable(device, item.name)]
        if not screen or any(not self.allows(device, item.name) for item in screen):
            return False
        generation = self._generation
        ticket = AdmissionTicket()
        done = self._tickets[ticket] = asyncio.Event()
        issued = asyncio.Event()
        ticket.set_issue_callback(lambda _: issued.set())

        def finish() -> None:
            self._tickets.pop(ticket, None)
            done.set()

        ticket.set_settle_callback(lambda _: finish())
        try:
            await self._bus.set_variables(
                device.device_id, device.peripheral_id, sets, ticket=ticket, write_class=write_class
            )
        finally:
            if not issued.is_set():
                finish()
        current = self._devices.get(device.peripheral_id)
        return (
            self._generation == generation
            and self.owner == "stock"
            and current is not None
            and self._matches(current)
        )

    async def fence(self, generation: int) -> bool:
        """Revoke before awaiting anything. False means broker cleanup debt only."""
        if type(generation) is not int or generation <= self._generation:
            raise ValueError("stale screen fence")
        self._generation = generation
        self._fenced = False
        self._revoke()
        await asyncio.wait_for(self._drain(), timeout=10)
        if generation != self._generation:
            raise ValueError("superseded screen fence")
        if self._connected:
            try:
                await asyncio.wait_for(self._withdraw(generation), timeout=5)
            except Exception:
                if generation == self._generation:
                    self._clean = False
        if generation != self._generation:
            raise ValueError("superseded screen fence")
        self._fenced = True
        return self._clean

    async def _drain(self) -> None:
        for pending in list(self._tickets.values()):
            await pending.wait()
        if self._sending:
            await asyncio.wait(tuple(self._sending))

    def _topic(self, key: str, owner: Owner) -> str:
        if owner == "kiosk":
            return f"{self._root}/set_{key}"
        entity = self._entities[key]
        assert entity.command_var is not None
        return aux_command_topic(self._panel, entity.peripheral_id, entity.command_var)

    async def _retain(self, topic: str, payload: str) -> None:
        if self._ledger is not None:
            if payload:
                await self._ledger.async_publish_confirmed(self._mqtt, topic, payload)
                return
            if topic in self._ledger.topics:
                await self._ledger.async_clear(self._mqtt, topic)
                return
        await self._mqtt.publish(topic, payload, retain=True, qos=1)

    async def _withdraw(self, generation: int) -> None:
        async with self._lock:
            if generation != self._generation or not self._connected:
                return
            for topic in sorted(self._subscribed):
                await self._mqtt.unsubscribe(topic)
                self._subscribed.remove(topic)
            for key, entity in self._entities.items():
                await self._retain(config_topic(entity), "")
                for owner in ("stock", "kiosk"):
                    await self._mqtt.publish(self._topic(key, owner), "", retain=True, qos=1)
            await self._mqtt.publish(f"{self._root}/state", "", retain=True, qos=1)
            for pid in self._bindings:
                # The saved inventory is a binding, never a state observation:
                # before the first read there is no live state to project.
                device = self._devices.get(pid)
                if device is None:
                    continue
                if not self._matches(device):
                    raise ValueError("changed screen binding")
                await self._native_state(device, stock=False, force=True)
            self._clean = self._connected and generation == self._generation

    async def _native_state(self, device: BrilliantDevice, *, stock: bool, force: bool) -> None:
        pid = device.peripheral_id
        fields = payload_fields(device)
        for entity in entities_for(device, self._panel):
            if (
                entity.value_key
                and screen_variable(device, entity.command_var)
                and (
                    not stock or not self._matches(device) or entity.value_key not in self._entities
                )
            ):
                fields.pop(entity.value_key, None)
        payload = json.dumps(fields, sort_keys=True) if fields else ""
        if force or self._published.get(pid) != payload:
            await self._retain(state_topic(self._panel, pid), payload)
            self._published[pid] = payload

    async def publish_native(self, pid: str, *, force: bool) -> None:
        async with self._lock:
            device = self._devices.get(pid)
            if device and device.kind in SCREEN_VARS and self._connected:
                await self._native_state(device, stock=self.owner == "stock", force=force)

    def _validate(self, observed: Observation) -> None:
        if not observed or not observed.keys() <= self._entities.keys():
            raise ValueError("unexpected screen observations")
        for key, value in observed.items():
            entity = self._entities[key]
            if entity.value_kind == "bool":
                if type(value) is not bool:
                    raise ValueError("expected boolean screen observation")
            elif (
                type(value) is not int
                or entity.min_value is None
                or entity.max_value is None
                or not entity.min_value <= value <= entity.max_value
            ):
                raise ValueError("invalid screen observation")

    async def _publish_observed(self, observed: Observation) -> None:
        await self._mqtt.publish(
            f"{self._root}/state", json.dumps(dict(observed), sort_keys=True), retain=True, qos=1
        )

    async def observe(self, generation: int, observed: Observation) -> None:
        """Publish a complete helper observation; commands never synthesize feedback."""
        snapshot = dict(observed)
        async with self._lock:
            if (
                type(generation) is not int
                or self.owner != "kiosk"
                or generation != self._generation
                or snapshot.keys() != self._observed.keys()
            ):
                raise ValueError("stale or changed screen observations")
            self._validate(snapshot)
            await self._publish_observed(snapshot)
            if generation == self._generation and self.owner == "kiosk":
                self._observed = snapshot

    async def route_kiosk(self, generation: int, observed: Observation) -> None:
        snapshot = dict(observed)
        self._validate(snapshot)
        if not await self._route("kiosk", generation, snapshot):
            raise RuntimeError("screen handoff incomplete")

    async def route_stock(self, generation: int) -> bool:
        """Call only after verified native handback; False keeps cleanup pending."""
        return await self._route("stock", generation, {})

    async def _route(self, owner: Owner, generation: int, observed: dict[str, bool | int]) -> bool:
        if type(generation) is not int or generation != self._generation or not self._fenced:
            raise ValueError("screen route requires a fresh completed fence")
        self._fenced = False
        if not self._clean or not self._authorized(owner, generation):
            return False
        try:
            return await asyncio.wait_for(self._commit(owner, generation, observed), timeout=5)
        except Exception:
            if generation == self._generation:
                self._revoke()
            return False

    async def _commit(self, owner: Owner, generation: int, observed: dict[str, bool | int]) -> bool:
        async with self._lock:
            if not self._authorized(owner, generation):
                return False
            self._observed = observed
            commands = await self._install(owner, generation)
            if not commands or not self._authorized(owner, generation):
                return False
            self._last_command = dict.fromkeys(commands, int(self._clock() * 1_000_000) - 1)
            self._commands = commands
            self._owner = owner
            return True

    async def _install(self, owner: Owner, generation: int) -> dict[str, str]:
        if owner == "kiosk":
            await self._publish_observed(self._observed)
        else:
            for pid in self._bindings:
                if not self._authorized(owner, generation):
                    return {}
                device = self._devices.get(pid)
                if device is None or not self._matches(device):
                    raise ValueError("missing native screen binding")
                await self._native_state(device, stock=True, force=True)
        commands = {}
        for key, entity in self._entities.items():
            if not self._authorized(owner, generation):
                return {}
            if owner == "kiosk" and key not in self._observed:
                continue
            pid = entity.peripheral_id
            current = self._devices.get(pid)
            if owner == "stock" and (
                current is None
                or not self._matches(current)
                or entity.command_var not in current.variables
            ):
                raise ValueError("missing native screen variable")
            topic = self._topic(key, owner)
            payload = screen_config(
                entity,
                state=f"{self._root}/state" if owner == "kiosk" else state_topic(self._panel, pid),
                command=topic,
                generation=generation,
                sw_version=self._sw_version,
            )
            await self._retain(config_topic(entity), payload)
            if not self._authorized(owner, generation):
                return {}
            if topic not in self._subscribed:
                self._subscribed.add(topic)
                await self._mqtt.subscribe(topic)
            commands[topic] = key
        return commands

    async def reconcile(self, sw_version: str | None) -> None:
        """Repair the committed routes; any mismatch closes them, never the bridge."""
        async with self._lock:
            self._sw_version = sw_version
            owner = self.owner
            if owner:
                generation = self._generation
                try:
                    installed = await self._install(owner, generation)
                except Exception:
                    installed = {}
                if not installed and generation == self._generation:
                    self._revoke()

    async def _on_message(self, topic: str, payload: str, retained: bool) -> None:
        key = self._commands.get(topic)
        if retained or not key or len(payload) > 96:
            return
        owner = self.owner
        generation = self._generation
        parts = payload.split(":")
        if (
            not owner
            or len(parts) != 3
            or parts[0] != str(generation)
            or not re.fullmatch(r"[0-9]{1,18}", parts[1])
        ):
            return
        issued = int(parts[1])
        if not 0 <= self._clock() * 1_000_000 - issued <= 5_000_000:
            return
        if issued <= self._last_command.get(topic, 0):
            return
        entity = self._entities[key]
        raw = parts[2]
        if entity.value_kind == "bool":
            if raw not in ("ON", "OFF"):
                return
        elif not re.fullmatch(r"[0-9]{1,4}(?:\.0+)?", raw):
            return
        value = translate_aux(
            raw, entity.value_kind, entity.invert, entity.min_value, entity.max_value
        )
        if value is None or (entity.value_kind == "int" and int(value) != int(float(raw))):
            return
        self._last_command[topic] = issued
        if owner == "kiosk":
            task = asyncio.create_task(self._send(generation, key, value))
            self._sending.add(task)
            task.add_done_callback(self._sending.discard)
            await asyncio.shield(task)
        else:
            device = self._devices.get(entity.peripheral_id)
            if device and entity.command_var and entity.command_var in device.variables:
                sets = [VarSet(entity.command_var, value)]
                if await self.write_native(device, sets, WriteClass.INTERACTIVE_FIFO):
                    await self._echo(entity.peripheral_id, sets)

    async def _send(self, generation: int, key: str, value: str) -> None:
        if generation == self._generation and self.owner == "kiosk":
            await self._hooks.send(generation, key, value)
