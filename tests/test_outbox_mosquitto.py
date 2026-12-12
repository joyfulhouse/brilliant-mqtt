"""Reproduce #113 on a disposable loopback Mosquitto with the real MQTT adapter."""

from __future__ import annotations

import asyncio
import json
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import aiomqtt
import pytest

from brilliant_mqtt.config import Settings
from brilliant_mqtt.ha_control_protocol import transport_status_topic
from brilliant_mqtt.mqttio import AioMqttAdapter
from brilliant_mqtt.scene_bridge import SceneBridge
from tests.fakes import FakeBus
from tests.test_scene_bridge import _PANEL, _execution, _mode_catalog, _scene_catalog
from tests.test_scene_outbox_quarantine import _MANIFEST_TOPIC, _Harness

_HOST = "127.0.0.1"


@pytest.fixture
def mosquitto_port(tmp_path: Path) -> Iterator[int]:
    executable = shutil.which("mosquitto")
    if executable is None:
        pytest.skip("requires a local Mosquitto 2.x executable")
    with socket.socket() as sock:
        sock.bind((_HOST, 0))
        port = sock.getsockname()[1]
    config = tmp_path / "mosquitto.conf"
    config.write_text(f"listener {port} {_HOST}\nallow_anonymous true\nmax_packet_size 235\n")
    with subprocess.Popen([executable, "-c", str(config)]) as broker:
        try:
            for _ in range(100):
                assert broker.poll() is None, "loopback Mosquitto exited during startup"
                try:
                    with socket.create_connection((_HOST, port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.02)
            else:
                pytest.fail("loopback Mosquitto did not start")
            yield port
        finally:
            broker.terminate()
            try:
                broker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                broker.kill()


async def test_packet_limit_quarantines_after_three_real_disconnects(
    tmp_path: Path, mosquitto_port: int
) -> None:
    settings = Settings(_PANEL, _HOST, "local", "unused", mqtt_port=mosquitto_port)
    harness = _Harness(tmp_path)
    oversized = "11111111-1111-4111-8111-111111111111"
    for session in range(4):
        bus = FakeBus(
            [_execution()],
            scoped_devices=[_scene_catalog("later"), _mode_catalog("away")],
        )
        mqtt = AioMqttAdapter(settings)
        lost = asyncio.Event()
        mqtt.on_connection_lost(lost.set)
        await mqtt.connect()
        bridge = SceneBridge(bus, mqtt, _PANEL, harness.path, harness.clock, session_signals=mqtt)
        try:
            await mqtt.publish(_MANIFEST_TOPIC, "{}", retain=True, qos=1)
            await bridge.async_start()
            if session == 0:
                await bus.emit(_execution(oversized, harness.clock.now_ms))
            if session < 3:
                await asyncio.wait_for(lost.wait(), timeout=5)
            else:
                await bus.emit(_execution("later", harness.clock.now_ms))
                # A round trip on the same connection fences the retained status updates.
                await mqtt.publish(_MANIFEST_TOPIC, "{}", retain=True, qos=1)
                async with aiomqtt.Client(_HOST, port=mosquitto_port) as observer:
                    for transport in ("scene", "mode"):
                        topic = transport_status_topic(transport, _PANEL)
                        await observer.subscribe(topic)
                        message = await asyncio.wait_for(anext(observer.messages), timeout=5)
                        assert message.retain and message.topic.value == topic
                        status = json.loads(message.payload)
                        assert status["available"] is False
                        assert status["reason"] == "outbox_quarantine"
                assert not lost.is_set()
        finally:
            await bridge.async_shutdown()
            await mqtt.disconnect()

        suspect = harness.suspect()
        assert suspect is not None
        assert len(suspect.failures) == min(session + 1, 3)
        assert (suspect.quarantined_at_ms is not None) == (session >= 2)
        events = json.loads(harness.path.read_text())["events"]
        assert len(events) == (2 if session == 3 else 1)
        assert all(event["delivered"] is False for event in events.values())
        await harness.clock.advance_ms(30_000)
