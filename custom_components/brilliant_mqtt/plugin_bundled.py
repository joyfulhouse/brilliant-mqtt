"""Integration-owned pins only. No real panel profile is approved."""

from .plugin_catalog import PluginCatalog, parse_catalog
from .plugin_manifest import DEFAULT_POLICY

BUNDLED_CATALOG = (
    b'{"schema_version":1,"revision":1,"entries":[],"revoked_manifest_sha256":[],'
    b'"revoked_artifact_sha256":[],"revoked_publisher_keys":[]}'
)
BUNDLED_MANIFESTS: dict[str, bytes] = {}
BUNDLED_POLICY = DEFAULT_POLICY


def load_catalog() -> PluginCatalog:
    return parse_catalog(BUNDLED_CATALOG, BUNDLED_MANIFESTS, BUNDLED_POLICY)
