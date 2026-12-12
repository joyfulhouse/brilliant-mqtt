"""MQTT Discovery topic builders and config payload serialiser.

No panel imports, no MQTT imports: pure Python / stdlib only.
All functions are pure (no I/O side-effects).
"""

from __future__ import annotations

import json

from brilliant_mqtt.mapping import EntityDescriptor, _discovery_object_id

# MQTT templates run on message receipt. expire_after also bounds silence;
# the fixed UTC deadline makes retained replay self-checking after a crash.
_MESH_WRITE_STATUS_TEMPLATE = """
{%- set status = value_json.get('mesh_write_status') -%}
{%- set deadline = value_json.get('mesh_write_deadline') -%}
{%- if status == 'pending' -%}
  {%- set current = as_timestamp(now()) -%}
  {%- if deadline is number and deadline is not boolean
      and deadline - deadline == 0
      and deadline <= current + 80 -%}
    {{- 'unconfirmed' if deadline <= current else 'pending' -}}
  {%- else -%}unknown{%- endif -%}
{%- elif status in ['idle', 'unconfirmed', 'contradicted', 'failed', 'superseded'] -%}
  {{- status -}}
{%- else -%}unknown{%- endif -%}
""".strip()

_MESH_WRITE_ATTRIBUTES_TEMPLATE = """
{%- set requested = value_json.get('mesh_requested') -%}
{%- set deadline = value_json.get('mesh_write_deadline') -%}
{%- set rpc = value_json.get('mesh_write_rpc') -%}
{{- {'mesh_requested': requested if requested is mapping else {},
     'mesh_write_rpc': rpc if value_json.get('mesh_write_status') in ['pending', 'unconfirmed']
       and rpc in ['accepted', 'unknown'] else none,
     'mesh_write_deadline': deadline if deadline is number and deadline is not boolean
       and deadline - deadline == 0 else none} | tojson -}}
""".strip()

# ---------------------------------------------------------------------------
# Topic builders
# ---------------------------------------------------------------------------


def config_topic(e: EntityDescriptor) -> str:
    """Return the HA MQTT Discovery config topic for *e*."""
    return f"homeassistant/{e.component}/{e.unique_id}/config"


def state_topic(panel: str, peripheral_id: str) -> str:
    """Return the retained JSON state topic for a peripheral."""
    return f"brilliant/{panel}/{peripheral_id}/state"


def command_topic(panel: str, peripheral_id: str) -> str:
    """Return the (primary JSON) command topic for a peripheral."""
    return f"brilliant/{panel}/{peripheral_id}/set"


def aux_command_topic(panel: str, peripheral_id: str, var: str) -> str:
    """Return the per-variable command topic for an auxiliary entity."""
    return f"brilliant/{panel}/{peripheral_id}/set_{var}"


def availability_topic(panel: str) -> str:
    """Return the LWT availability topic for an entire panel."""
    return f"brilliant/{panel}/availability"


def meta_topic(panel: str) -> str:
    """Return the retained bridge meta topic (agent_version + panel_firmware).

    Machine contract for the companion HA integration: it watches this topic to
    detect firmware OTAs and to drive the agent-update entity. (The Bridge skips
    publishing it for the reserved "mesh" pseudo-panel — no single host behind
    it; see Bridge.reconcile.)
    """
    return f"brilliant/{panel}/bridge"


# ---------------------------------------------------------------------------
# Discovery payload builder
# ---------------------------------------------------------------------------


def device_block(
    panel: str,
    sw_version: str | None = None,
    *,
    device_name: str | None = None,
    peripheral_id: str | None = None,
) -> dict[str, object]:
    """Return the canonical HA MQTT Discovery ``device`` block for *panel*."""
    if panel == "mesh":
        # "mesh" is a RESERVED panel slug: the whole-home BLE mesh pseudo-panel.
        # Its namespace is publisher-agnostic — any panel may hold leadership
        # and publish it — so the HA device must not carry any panel's name.
        resolved_name = device_name or "BLE Mesh"
        device_identifier = _discovery_object_id("mesh", peripheral_id or "mesh")
        model = "BLE Mesh"
    else:
        # Display name only — identifiers/topics/unique_id keep the raw slug.
        panel_display = panel.replace("_", " ").replace("-", " ").title()
        resolved_name = f"Brilliant {panel_display}"
        device_identifier = f"brilliant_panel_{panel}"
        model = "Control"

    device: dict[str, object] = {
        "identifiers": [device_identifier],
        "manufacturer": "Brilliant",
        "model": model,
        "name": resolved_name,
    }
    if sw_version is not None:
        device["sw_version"] = sw_version
    return device


def config_payload(e: EntityDescriptor, sw_version: str | None = None) -> str:
    """Return a sorted-keys JSON string for HA MQTT Discovery.

    Common fields are present for every component; per-component fields are
    added below.  The value_template for binary_sensor and sensor is built
    from ``e.value_key`` so there are no hardcoded key names here.

    *sw_version*, when provided, is added to the device block (so the HA device
    page shows the panel firmware). When None, the PRIMARY light/switch payloads
    are byte-identical to the pre-Milestone-10 form.
    """
    _state_topic = state_topic(e.panel, e.peripheral_id)
    _avail_topic = availability_topic(e.panel)
    _cmd_topic = command_topic(e.panel, e.peripheral_id)

    device = device_block(
        e.panel,
        sw_version=sw_version,
        device_name=e.device_name or e.name,
        peripheral_id=e.peripheral_id,
    )

    payload: dict[str, object] = {
        "availability": [{"topic": _avail_topic}],
        "device": device,
        "name": e.name,
        "state_topic": _state_topic,
        "unique_id": e.unique_id,
    }

    if e.component == "light":
        payload["brightness"] = e.supports_brightness
        payload["command_topic"] = _cmd_topic
        payload["schema"] = "json"

    elif e.component == "switch":
        if e.command_var is not None:
            # Aux switch: plain ON/OFF on a per-variable command topic.
            payload["command_topic"] = aux_command_topic(e.panel, e.peripheral_id, e.command_var)
            payload["payload_off"] = "OFF"
            payload["payload_on"] = "ON"
            payload["state_off"] = "OFF"
            payload["state_on"] = "ON"
            payload["value_template"] = f"{{{{ 'ON' if value_json.{e.value_key} else 'OFF' }}}}"
        else:
            # Primary switch: JSON command payload (unchanged from pre-M10).
            payload["command_topic"] = _cmd_topic
            payload["payload_off"] = '{"state": "OFF"}'
            payload["payload_on"] = '{"state": "ON"}'
            payload["state_off"] = "OFF"
            payload["state_on"] = "ON"
            payload["value_template"] = "{{ value_json.state }}"

    elif e.component == "binary_sensor":
        if e.device_class is not None:
            payload["device_class"] = e.device_class
        payload["value_template"] = f"{{{{ 'ON' if value_json.{e.value_key} else 'OFF' }}}}"

    elif e.component == "sensor":
        if e.device_class is not None:
            payload["device_class"] = e.device_class
        if e.unit is not None:
            payload["unit_of_measurement"] = e.unit
        payload["value_template"] = f"{{{{ value_json.{e.value_key} }}}}"
        if e.value_key == "mesh_write_status":
            payload["value_template"] = _MESH_WRITE_STATUS_TEMPLATE
            payload["expire_after"] = 80
            payload["json_attributes_topic"] = _state_topic
            payload["json_attributes_template"] = _MESH_WRITE_ATTRIBUTES_TEMPLATE

    elif e.component == "number":
        payload["command_topic"] = aux_command_topic(e.panel, e.peripheral_id, e.command_var or "")
        # Omit unset bounds entirely: serializing them as JSON null makes HA
        # silently reject the whole discovery config.
        if e.max_value is not None:
            payload["max"] = e.max_value
        if e.min_value is not None:
            payload["min"] = e.min_value
        payload["mode"] = "slider"
        if e.step is not None:
            payload["step"] = e.step
        payload["value_template"] = f"{{{{ value_json.{e.value_key} }}}}"

    elif e.component == "button":
        # HA mqtt button is command-side only: no state_topic/value_template.
        payload.pop("state_topic", None)
        payload["command_topic"] = aux_command_topic(e.panel, e.peripheral_id, e.command_var or "")
        payload["payload_press"] = "PRESS"

    # Optional cross-component fields (added after the per-component block so a
    # component never has to special-case them).
    if e.entity_category is not None:
        payload["entity_category"] = e.entity_category
    if not e.enabled_by_default:
        payload["enabled_by_default"] = False
    if e.state_class is not None:
        payload["state_class"] = e.state_class

    return json.dumps(payload, sort_keys=True)


def screen_config(
    entity: EntityDescriptor,
    *,
    command: str,
    state: str,
    generation: int,
    sw_version: str | None,
) -> str:
    """Keep the same entity identity, but fence even queued HA commands.

    The per-topic issuance timestamp doubles as a monotonically increasing
    command ID. The bridge checks freshness independently of the template.
    """
    config = json.loads(config_payload(entity, sw_version=sw_version))
    config["state_topic"] = state
    config["command_topic"] = command
    config["command_template"] = (
        f"{generation}:" + "{{ (now().timestamp() * 1000000) | int }}:{{ value }}"
    )
    return json.dumps(config, sort_keys=True)
