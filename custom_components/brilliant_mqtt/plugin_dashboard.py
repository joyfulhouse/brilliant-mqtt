"""HA-owned render plans: no host origins, credentials or execution authority."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar

from homeassistant.config_entries import ConfigEntry

from .const import CONF_IDENTITY_FINGERPRINT, CONF_PANEL, SUBENTRY_TYPE_PANEL
from .entry_data import EntryDataError, PanelConfig
from .plugin_manifest import digest
from .shell import HostIdentity, PanelIdentityError

ASSIGNMENTS = "dashboard_assignments"
_SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_DASHBOARD = re.compile(r"lovelace|[a-z0-9][a-z0-9_]*(?:-[a-z0-9_]+)+")
_RESERVED = frozenset({"developer-tools", "media-browser", "shopping-list"})


def dashboard_path(value: object) -> str:
    """Accept a canonical dashboard and optional view, never a URL to resolve."""
    if isinstance(value, str) and value.startswith("/") and len(value) <= 130:
        parts = value[1:].split("/")
        if (
            len(parts) in (1, 2)
            and parts[0] not in _RESERVED
            and _DASHBOARD.fullmatch(parts[0])
            and all(_SEGMENT.fullmatch(part) for part in parts)
        ):
            return value
    raise ValueError("invalid_dashboard_path")


@dataclass(frozen=True)
class DashboardAssignment:
    panel: str
    fingerprint: str = field(repr=False)
    path: str = field(repr=False)
    manifest_sha256: str
    css_width: ClassVar[int] = 360
    css_height: ClassVar[int] = 640
    device_scale_factor: ClassVar[int] = 2

    def __post_init__(self) -> None:
        dashboard_path(self.path)
        if self.manifest_sha256 != "":
            digest(self.manifest_sha256)

    def renderer_config(self) -> dict[str, str | int]:
        return {
            "panel": self.panel,
            "path": self.path,
            "css_width": self.css_width,
            "css_height": self.css_height,
            "device_scale_factor": self.device_scale_factor,
        }


def physical_panel(entry: ConfigEntry[Any], subentry_id: str) -> PanelConfig | None:
    """Require a settled one-to-one mapping between slug, subentry and SSH key."""
    current = entry.subentries.get(subentry_id)
    if current is None:
        return None
    try:
        panel = PanelConfig.from_subentry(current)
        HostIdentity(panel.ssh_host_key, panel.identity_fingerprint)
    except (EntryDataError, PanelIdentityError):
        return None
    if panel.provisioning_transaction_id or any(
        other.subentry_type == SUBENTRY_TYPE_PANEL
        and other.subentry_id != subentry_id
        and (
            other.data.get(CONF_PANEL) == panel.panel
            or other.data.get(CONF_IDENTITY_FINGERPRINT) == panel.identity_fingerprint
        )
        for other in entry.subentries.values()
    ):
        return None
    return panel


def assignment_for(entry: ConfigEntry[Any], subentry_id: str) -> DashboardAssignment | None:
    """Never carry a stored assignment over to a replacement device or another slug."""
    stored = entry.options.get(ASSIGNMENTS)
    if not isinstance(stored, Mapping):
        return None
    record = stored.get(subentry_id)
    if not isinstance(record, Mapping) or set(record) != {
        "panel",
        "fingerprint",
        "path",
        "manifest_sha256",
    }:
        return None
    panel = physical_panel(entry, subentry_id)
    if (
        panel is None
        or record["panel"] != panel.panel
        or record["fingerprint"] != panel.identity_fingerprint
    ):
        return None
    try:
        return DashboardAssignment(**record)
    except ValueError:
        return None
