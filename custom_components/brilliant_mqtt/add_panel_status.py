"""In-memory, redacted record of the last Add-panel refusal (#226).

Diagnostics combine it with the provisioning journal so a reporter can share
which condition blocks re-adding a panel without exporting addresses or IDs.
It is never persisted and never gates provisioning.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from homeassistant.core import HomeAssistant

from .const import DOMAIN
from .panel_ops import SnapshotProbeDetail, UnsettledService

DATA_ADD_PANEL_LAST_FAILURE = "add_panel_last_failure"
_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class AddPanelFailure:
    """One allowlisted refusal code and, for a snapshot refusal, the refusing branch."""

    code: str
    service: UnsettledService | None = None
    probe_detail: SnapshotProbeDetail | None = None

    def as_diagnostics(self) -> dict[str, object]:
        service = self.service
        data: dict[str, object] = {
            "code": self.code,
            "service": None
            if service is None
            else {
                "component": service.component,
                "active_state": service.active_state,
                "sub_state": service.sub_state,
            },
        }
        if self.probe_detail is not None:
            data["probe_detail"] = self.probe_detail.as_diagnostics()
        return data


def record_add_panel_failure(
    hass: HomeAssistant,
    code: str,
    service: UnsettledService | None = None,
    probe_detail: SnapshotProbeDetail | None = None,
) -> None:
    """Replace the last refusal; text that is not a bounded code is kept as ``unknown``."""
    safe = isinstance(code, str) and _CODE.fullmatch(code) is not None
    failure = AddPanelFailure(
        code if safe else _UNKNOWN,
        service if safe and isinstance(service, UnsettledService) else None,
        probe_detail
        if safe
        and code == "snapshot_probe_failed"
        and isinstance(probe_detail, SnapshotProbeDetail)
        else None,
    )
    domain_data: dict[str, Any] = hass.data.setdefault(DOMAIN, {})
    domain_data[DATA_ADD_PANEL_LAST_FAILURE] = failure


def clear_add_panel_failure(hass: HomeAssistant) -> None:
    """Forget the last refusal once a panel was added."""
    domain_data = hass.data.get(DOMAIN)
    if isinstance(domain_data, dict):
        domain_data.pop(DATA_ADD_PANEL_LAST_FAILURE, None)


def last_add_panel_failure(hass: HomeAssistant) -> AddPanelFailure | None:
    domain_data = hass.data.get(DOMAIN)
    if not isinstance(domain_data, dict):
        return None
    failure = domain_data.get(DATA_ADD_PANEL_LAST_FAILURE)
    return failure if isinstance(failure, AddPanelFailure) else None
