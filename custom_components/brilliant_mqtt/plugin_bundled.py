"""Integration-owned pins only. No real panel profile is approved."""

import re

from .plugin_catalog import PluginCatalog, parse_catalog
from .plugin_manifest import (
    DEFAULT_POLICY,
    PluginManifest,
    PluginValidationError,
    digest,
    integer,
    object_fields,
    parse_document,
    sequence,
    text,
)
from .plugin_staging import ReviewedFile

BUNDLED_CATALOG = (
    b'{"schema_version":1,"revision":1,"entries":[],"revoked_manifest_sha256":[],'
    b'"revoked_artifact_sha256":[],"revoked_publisher_keys":[]}'
)
BUNDLED_MANIFESTS: dict[str, bytes] = {}
BUNDLED_POLICY = DEFAULT_POLICY
KIOSK_INVENTORIES: dict[str, bytes] = {}


def load_catalog() -> PluginCatalog:
    return parse_catalog(BUNDLED_CATALOG, BUNDLED_MANIFESTS, BUNDLED_POLICY)


def kiosk_inventory(release: PluginManifest) -> tuple[ReviewedFile, ...]:
    """Check the integration-reviewed client build receipt, never a remote sidecar."""
    document = parse_document(release.raw)
    runtime = object_fields(document["runtime"], None)
    compatibility = object_fields(document["compatibility"], None)
    capabilities = object_fields(document["capabilities"], None)
    entrypoint = "bin/ha-kiosk-client"
    if (
        release.id != "ha_kiosk"
        or runtime["adapter"] != "ha_kiosk"
        or runtime["entrypoint"] != entrypoint
        or compatibility["architectures"] != ["armv7l"]
        or capabilities["display_takeover"] is not True
        or object_fields(capabilities["ha"], None)["layout"] != "configured_dashboard"
        or [item.identity for item in release.replaces] != ["switch_ui_app.service"]
    ):
        raise PluginValidationError("invalid_kiosk_profile")
    receipt = object_fields(
        parse_document(KIOSK_INVENTORIES.get(release.manifest_sha256, b"")),
        {"sha256", "size_bytes", "files"},
    )
    artifact = release.artifact
    if digest(receipt["sha256"]) != artifact.sha256:
        raise PluginValidationError("kiosk_inventory_mismatch")
    integer(receipt["size_bytes"], artifact.size_bytes, artifact.size_bytes)
    files: dict[str, ReviewedFile] = {}
    remaining = artifact.unpacked_bytes_max
    for raw in sequence(receipt["files"]):
        item = object_fields(raw, {"path", "size_bytes", "sha256", "mode"})
        name = text(item["path"])
        if name in files or (
            name != entrypoint
            and not re.fullmatch(r"brilliant_kiosk_client/[A-Za-z0-9_]+\.py", name)
        ):
            raise PluginValidationError("invalid_kiosk_member")
        mode = 0o755 if name == entrypoint else 0o644
        size = integer(item["size_bytes"], 0, remaining)
        remaining -= size
        files[name] = ReviewedFile(
            name, size, digest(item["sha256"]), integer(item["mode"], mode, mode)
        )
    if entrypoint not in files or "brilliant_kiosk_client/__init__.py" not in files:
        raise PluginValidationError("missing_kiosk_member")
    integer(len(files), 2, artifact.files_max)
    return tuple(files.values())
