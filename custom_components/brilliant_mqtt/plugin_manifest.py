"""Strict, pure plugin metadata validation. This module cannot activate a plugin."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import NoReturn
from urllib.parse import urlsplit

MAX_DOCUMENT_BYTES = 64 * 1024
MAX_ARTIFACT_BYTES = 64 * 1024 * 1024
MAX_UNPACKED_BYTES = 256 * 1024 * 1024
MAX_FILES = 4096
_ID = re.compile(r"[a-z][a-z0-9_]{0,63}")
_VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_REPLACEMENT_UNIT = re.compile(r"[a-zA-Z0-9_@.-]+\.(?:service|timer|socket|target|slice)")
# These activators start the same-named service by default.
_SERVICE_SUFFIXES = (".service", ".socket", ".timer", ".path")
_CONFIGURATION_UNIT_TYPES = frozenset(
    {
        "service",
        "socket",
        "device",
        "mount",
        "automount",
        "swap",
        "target",
        "path",
        "timer",
        "slice",
        "scope",
    }
)
_PROTECTED_STEMS = frozenset(
    {
        "message_bus",
        "emperor",
        "zygote",
        "fork-server",
        "bootstrap",
        "monitor",
        "wifi",
        "hardware",
        "gangbox_peripherals",
        "faceplate_peripheral",
        "control_notification",
        "config_peripherals",
        "object_store_peripheral",
        "discovery_peripheral",
        "execution",
        "brilliant-mqtt",
        "brilliant-bus-watchdog",
        "brilliant-wifi-watchdog",
        "brilliant-plugin-helper",
        "brilliant-plugin-rescue",
        "bridge",
        "bus_watchdog",
        "wifi_watchdog",
    }
)
_PROTECTED_PATHS = (
    "/data/switch-embedded",
    "/data/switch-ui",
    "/var/run/brilliant",
    "/var/run/brilliant-mqtt",
    "/run/brilliant",
    "/run/brilliant-mqtt",
    "/var/brilliant-mqtt",
    "/var/lib/brilliant-plugin-recovery",
    "/etc/brilliant-mqtt.env",
)
_UNIT_SEARCH_DIRECTORIES = (
    "/etc/systemd/system.control",
    "/run/systemd/system.control",
    "/run/systemd/transient",
    "/run/systemd/generator.early",
    "/etc/systemd/system",
    "/etc/systemd/system.attached",
    "/run/systemd/system",
    "/run/systemd/system.attached",
    "/run/systemd/generator",
    "/usr/local/lib/systemd/system",
    "/usr/lib/systemd/system",
    "/lib/systemd/system",
    "/run/systemd/generator.late",
)
_SHARED_DROPIN_DIRECTORIES = frozenset(f"{unit_type}.d" for unit_type in _CONFIGURATION_UNIT_TYPES)
# A replacement may mutate only its own unit files, drop-ins and enablement links
# in these persistent/runtime configuration directories. Generator and transient
# output is not owned configuration.
_UNIT_CONFIGURATION_DIRECTORIES = tuple(
    directory
    for directory in _UNIT_SEARCH_DIRECTORIES
    if "generator" not in directory and directory != "/run/systemd/transient"
)
_DROPIN_FILE = re.compile(r"[a-zA-Z0-9_@.-]+\.conf")
_ENABLEMENT_SUFFIXES = (".wants", ".requires", ".upholds")
# Typed systemd edges, always recorded on the unit that declares the property.
# Stopping, disabling or masking a unit never stops what it merely needs or
# orders against, so such edges do not widen a replacement's stop impact.
_EDGE_KINDS = frozenset(
    {
        "requires",
        "requisite",
        "wants",
        "binds_to",
        "part_of",
        "upholds",
        "after",
        "before",
        "conflicts",
        "propagates_stop_to",
        "on_success",
        "on_failure",
        "triggers",
    }
)
# Stopping, failing or later restoring the source changes the target.
_FORWARD_IMPACT_EDGES = frozenset(
    {"conflicts", "propagates_stop_to", "on_success", "on_failure", "triggers"}
)
# The source stops or cannot start when its target is stopped, masked or restored.
_REVERSE_IMPACT_EDGES = frozenset({"requires", "requisite", "binds_to", "part_of", "conflicts"})
# Existing component IDs share the per-panel registry and its migration path.
_COMPONENT_IDS = frozenset(
    {"bridge", "voice", "wifi_watchdog", "bus_watchdog", "ha_mirror", "hue_ca"}
)
RESERVED_PLUGIN_IDS = _COMPONENT_IDS | frozenset(
    stem for stem in _PROTECTED_STEMS if _ID.fullmatch(stem) is not None
)


class PluginValidationError(ValueError):
    """Metadata is unsupported or disagrees with reviewed integration policy."""


@dataclass(frozen=True)
class Replacement:
    target: str
    kind: str
    identity: str
    firmware_adapter: str


@dataclass(frozen=True)
class UnitEdge:
    """One systemd dependency property, recorded on the unit that declares it."""

    kind: str
    unit: str


@dataclass(frozen=True)
class UnitTopology:
    """Trusted firmware-profile evidence; never supplied by a manifest/catalog.

    `dependencies` are untyped edges. They are treated conservatively, as if
    stopping either end could stop the other. Use typed `edges` to record
    prerequisites that a replacement stop cannot affect.
    """

    identity: str
    aliases: tuple[str, ...] = ()
    dependencies: tuple[str, ...] = ()
    paths: tuple[str, ...] = ()
    edges: tuple[UnitEdge, ...] = ()


@dataclass(frozen=True)
class ValidationPolicy:
    """Compiled-in reviewed policy; all qualification allowlists start empty."""

    adapters: frozenset[str] = frozenset()
    resources_profiles: frozenset[str] = frozenset()
    firmware_profiles: frozenset[str] = frozenset()
    health_profiles: frozenset[str] = frozenset()
    origins: frozenset[str] = frozenset()
    replacement_allowlist: frozenset[Replacement] = frozenset()
    topology: tuple[UnitTopology, ...] = ()
    qualified_firmware_profile: str | None = None


@dataclass(frozen=True)
class Artifact:
    url: str
    sha256: str
    size_bytes: int
    unpacked_bytes_max: int
    files_max: int


DEFAULT_POLICY = ValidationPolicy()


@dataclass(frozen=True)
class PluginManifest:
    id: str
    version: str
    publisher: str
    artifact: Artifact
    replaces: tuple[Replacement, ...]
    manifest_sha256: str
    raw: bytes
    firmware_profiles: tuple[str, ...] = ()


def _fail() -> NoReturn:
    # Errors contain no submitted metadata or provider URLs.
    raise PluginValidationError("invalid_plugin_metadata")


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            _fail()
        result[key] = value
    return result


def _constant(_value: str) -> object:
    _fail()
    return None


def parse_document(raw: bytes) -> dict[str, object]:
    """Bounded strict UTF-8 JSON, including nested duplicate-key refusal."""
    if type(raw) is not bytes or not raw or len(raw) > MAX_DOCUMENT_BYTES:
        _fail()
    try:
        document: object = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant
        )
    except (UnicodeError, ValueError, RecursionError):
        raise PluginValidationError("invalid_plugin_metadata") from None
    _check_depth(document, 0)
    return object_fields(document, None)


def _check_depth(value: object, depth: int) -> None:
    if depth > 16:
        _fail()
    if isinstance(value, dict):
        for child in value.values():
            _check_depth(child, depth + 1)
    elif isinstance(value, list):
        for child in value:
            _check_depth(child, depth + 1)


def object_fields(value: object, keys: set[str] | None) -> dict[str, object]:
    if not isinstance(value, dict) or any(type(key) is not str for key in value):
        raise PluginValidationError("invalid_plugin_metadata")
    result = {str(key): item for key, item in value.items()}
    if keys is not None and result.keys() != keys:
        _fail()
    return result


def text(value: object) -> str:
    if not isinstance(value, str) or not value or len(value) > 2048:
        raise PluginValidationError("invalid_plugin_metadata")
    if any(ord(char) < 32 or ord(char) > 126 for char in value):
        _fail()
    return value


def identifier(value: object) -> str:
    result = text(value)
    if _ID.fullmatch(result) is None:
        _fail()
    return result


def version(value: object) -> str:
    result = text(value)
    if _VERSION.fullmatch(result) is None:
        _fail()
    return result


def digest(value: object) -> str:
    result = text(value)
    if _DIGEST.fullmatch(result) is None:
        _fail()
    return result


def integer(value: object, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise PluginValidationError("invalid_plugin_metadata")
    return value


def sequence(value: object) -> list[object]:
    if not isinstance(value, list) or len(value) > 128:
        raise PluginValidationError("invalid_plugin_metadata")
    return value


def strings(value: object, allowed: frozenset[str] | None = None) -> tuple[str, ...]:
    result = tuple(text(item) for item in sequence(value))
    if len(set(result)) != len(result) or (allowed is not None and not set(result) <= allowed):
        _fail()
    return result


def _https_origin(value: str, *, origin_only: bool = False) -> tuple[str, str, int]:
    try:
        parsed = urlsplit(value)
        port = parsed.port if parsed.port is not None else 443
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or port == 0
            or parsed.username is not None
            or parsed.password is not None
            or "#" in value
            or "\\" in value
            or any(char.isspace() for char in value)
            or (origin_only and (parsed.path not in ("", "/") or "?" in value))
        ):
            _fail()
    except ValueError:
        raise PluginValidationError("invalid_plugin_metadata") from None
    return parsed.scheme, parsed.hostname, port


def https_url(value: object, origins: frozenset[str] | None = None) -> str:
    result = text(value)
    origin = _https_origin(result)
    if origins is not None and origin not in {
        _https_origin(text(allowed), origin_only=True) for allowed in origins
    }:
        _fail()
    return result


def _qualified(value: object, allowed: frozenset[str]) -> str:
    result = identifier(value)
    if result not in allowed:
        _fail()
    return result


def _protected_unit(value: str, known_names: frozenset[str] = frozenset()) -> bool:
    base, dot, unit_type = value.rpartition(".")
    stem = (base if dot else value).split("@", 1)[0]
    suffix = f".{unit_type}"
    related_suffixes = _SERVICE_SUFFIXES if suffix in _SERVICE_SUFFIXES else (suffix,)
    # Symbolic targets have no type and must match protected names of any type.
    known_stems = {
        name.rsplit(".", 1)[0].split("@", 1)[0]
        for name in known_names
        if not dot or name.endswith(related_suffixes)
    }
    protected_stems = _PROTECTED_STEMS | known_stems
    return (
        stem in protected_stems
        or "watchdog" in stem
        or (stem.endswith("-") and any(name.startswith(stem) for name in protected_stems))
    )


def _unit(value: str, known_names: frozenset[str] = frozenset()) -> None:
    if _REPLACEMENT_UNIT.fullmatch(value) is None or ".." in value:
        _fail()
    if _protected_unit(value, known_names):
        _fail()


def _canonical_path(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (
        not value.startswith("/")
        or value.startswith("//")
        or str(path) != value
        or ".." in path.parts
        or "\\" in value
    ):
        _fail()
    return path


def _paths_overlap(first: str, second: str) -> bool:
    return (
        first == second
        or first.startswith(second.rstrip("/") + "/")
        or second.startswith(first.rstrip("/") + "/")
    )


def _path(value: str, known_names: frozenset[str] = frozenset()) -> None:
    path = _canonical_path(value)
    for directory in _UNIT_SEARCH_DIRECTORIES:
        if value == directory or directory.startswith(value.rstrip("/") + "/"):
            _fail()
        if value.startswith(directory + "/"):
            first_child = value[len(directory) + 1 :].split("/", 1)[0]
            if first_child in _SHARED_DROPIN_DIRECTORIES:
                _fail()
    for protected in _PROTECTED_PATHS:
        if (
            value == protected
            or value.startswith(protected + "/")
            or protected.startswith(value.rstrip("/") + "/")
        ):
            _fail()
    for part in path.parts:
        unit = part
        for suffix in (".d", ".wants", ".requires", ".upholds"):
            unit = unit.removesuffix(suffix)
        # Configuration can affect core units outside the replacement grammar.
        name, _, unit_type = unit.rpartition(".")
        if name and unit_type in _CONFIGURATION_UNIT_TYPES:
            if ".." in unit or _protected_unit(unit, known_names):
                _fail()


def _is_unit_configuration_name(value: str) -> bool:
    name, dot, unit_type = value.rpartition(".")
    return (
        bool(dot)
        and unit_type in _CONFIGURATION_UNIT_TYPES
        and re.fullmatch(r"[a-zA-Z0-9:_@.-]+", name) is not None
        and ".." not in name
    )


def _owned_unit_path(value: str, names: tuple[str, ...]) -> None:
    """Allow only a unit's own file, drop-ins and enablement links."""
    for directory in _UNIT_CONFIGURATION_DIRECTORIES:
        if not value.startswith(directory + "/"):
            continue
        parts = value[len(directory) + 1 :].split("/")
        if len(parts) == 1 and parts[0] in names:
            return
        if parts[0] in {f"{name}.d" for name in names} and (
            len(parts) == 1 or (len(parts) == 2 and _DROPIN_FILE.fullmatch(parts[1]) is not None)
        ):
            return
        if (
            len(parts) == 2
            and parts[1] in names
            and parts[0].endswith(_ENABLEMENT_SUFFIXES)
            and _is_unit_configuration_name(parts[0].rsplit(".", 1)[0])
        ):
            return
    _fail()


def _edge_targets(node: UnitTopology) -> tuple[str, ...]:
    return (*node.dependencies, *(edge.unit for edge in node.edges))


def _check_edges(nodes: dict[str, UnitTopology], topology: tuple[UnitTopology, ...]) -> None:
    for node in topology:
        if type(node.edges) is not tuple:
            _fail()
        for edge in node.edges:
            if (
                type(edge) is not UnitEdge
                or type(edge.unit) is not str
                or edge.kind not in _EDGE_KINDS
            ):
                _fail()
        for target in _edge_targets(node):
            if target not in nodes:
                _fail()


def _stop_impact(
    replacement: Replacement, nodes: dict[str, UnitTopology], policy: ValidationPolicy
) -> list[UnitTopology]:
    """Units stopped, disabled, triggered or restored with the replacement target.

    Untyped dependencies propagate both ways. Typed prerequisites and ordering
    do not, so a target may share ordinary boot prerequisites with core.
    """
    affected: list[UnitTopology] = []
    visited: set[str] = set()
    pending = [replacement.identity]
    while pending:
        name = pending.pop()
        _unit(name)
        node = nodes.get(name)
        if node is None:
            _fail()
            continue
        if node.identity in visited:
            continue
        visited.add(node.identity)
        affected.append(node)
        names = (node.identity, *node.aliases)
        pending.extend(node.dependencies)
        pending.extend(edge.unit for edge in node.edges if edge.kind in _FORWARD_IMPACT_EDGES)
        for other in policy.topology:
            if any(dependency in names for dependency in other.dependencies) or any(
                edge.kind in _REVERSE_IMPACT_EDGES and edge.unit in names for edge in other.edges
            ):
                pending.append(other.identity)
    return affected


def guard_protected_core(manifest: PluginManifest, policy: ValidationPolicy) -> None:
    """Resolve every trusted alias/edge; unknown or protected edges fail closed.

    No filesystem probes occur here. A profile must already have resolved real
    path links and external supervisors into this topology before qualification.
    """
    if manifest.replaces and (
        policy.qualified_firmware_profile is None
        or manifest.firmware_profiles != (policy.qualified_firmware_profile,)
        or policy.qualified_firmware_profile not in policy.firmware_profiles
    ):
        _fail()
    if len(policy.topology) > 128:
        _fail()
    nodes: dict[str, UnitTopology] = {}
    for profile_node in policy.topology:
        for name in (profile_node.identity, *profile_node.aliases):
            if name in nodes:
                _fail()
            nodes[name] = profile_node
    _check_edges(nodes, policy.topology)
    # A prerequisite of core is itself core, even if its name looks optional.
    # Every typed edge from core, including ordering, protects its target.
    protected: set[str] = set()
    pending = [name for name in nodes if _protected_unit(name)]
    for profile_node in policy.topology:
        for profile_path in profile_node.paths:
            _canonical_path(profile_path)
            try:
                _path(profile_path)
            except PluginValidationError:
                pending.append(profile_node.identity)
    # Path ownership can reveal another core owner whose prerequisites and paths
    # must then be protected too. Each iteration adds at least one of 128 nodes.
    while True:
        while pending:
            name = pending.pop()
            if name in protected:
                continue
            node = nodes.get(name)
            if node is None:
                _fail()
            protected.update((node.identity, *node.aliases))
            pending.extend(_edge_targets(node))
        protected_profile_paths = tuple(
            path
            for profile_node in policy.topology
            if profile_node.identity in protected
            for path in profile_node.paths
        )
        for profile_node in policy.topology:
            if profile_node.identity in protected:
                continue
            touches_core = any(
                _protected_unit(name, frozenset(protected))
                for name in (profile_node.identity, *profile_node.aliases)
            ) or any(
                _paths_overlap(path, protected_path)
                for path in profile_node.paths
                for protected_path in protected_profile_paths
            )
            for path in profile_node.paths:
                try:
                    _path(path, frozenset(protected))
                except PluginValidationError:
                    touches_core = True
            if touches_core:
                pending.append(profile_node.identity)
        if not pending:
            break
    checked: set[str] = set()

    def check_cycle(name: str, visiting: frozenset[str]) -> None:
        node = nodes.get(name)
        if node is None or node.identity in visiting:
            _fail()
            return
        if node.identity in checked:
            return
        for dependency in _edge_targets(node):
            check_cycle(dependency, visiting | {node.identity})
        checked.add(node.identity)

    for name in nodes:
        check_cycle(name, frozenset())
    for replacement in manifest.replaces:
        if _protected_unit(replacement.target, frozenset(protected)):
            _fail()
        _unit(replacement.identity)
        if replacement not in policy.replacement_allowlist:
            _fail()
        for node in _stop_impact(replacement, nodes, policy):
            names = (node.identity, *node.aliases)
            for identity in names:
                _unit(identity)
                if identity in protected:
                    _fail()
            for path in node.paths:
                _path(path, frozenset(protected))
                _owned_unit_path(path, names)
                for protected_path in protected_profile_paths:
                    if _paths_overlap(path, protected_path):
                        _fail()


def _plugin_id(value: object) -> str:
    result = identifier(value)
    if result in RESERVED_PLUGIN_IDS or "watchdog" in result:
        _fail()
    return result


def _capabilities(
    value: object, plugin_id: str, policy: ValidationPolicy
) -> tuple[bool, tuple[str, ...]]:
    """Return display takeover and hardware for the cross-field ownership check."""
    capabilities = object_fields(
        value,
        {
            "network_egress",
            "network_listeners",
            "microphone",
            "camera",
            "display_takeover",
            "personal_media",
            "provider_accounts",
            "ha",
            "bus",
            "hardware",
            "secrets",
            "retention",
        },
    )
    for key in ("microphone", "camera", "display_takeover", "personal_media"):
        if type(capabilities[key]) is not bool:
            _fail()
    # These grants need additional capture/listener/provider contracts in a later slice.
    for key in ("microphone", "camera", "personal_media"):
        if capabilities[key] is not False:
            _fail()
    for key in ("network_listeners", "provider_accounts", "secrets"):
        if sequence(capabilities[key]):
            _fail()
    for origin in strings(capabilities["network_egress"]):
        _https_origin(origin, origin_only=True)
        https_url(origin, policy.origins)
    hardware = strings(capabilities["hardware"], frozenset({"display", "backlight", "touchscreen"}))
    ha = object_fields(capabilities["ha"], {"layout", "reads", "actions"})
    if ha["layout"] not in ("none", "configured_dashboard"):
        _fail()
    strings(ha["reads"], frozenset({"configured_entities"}))
    strings(ha["actions"], frozenset())
    bus = object_fields(capabilities["bus"], {"reads", "writes"})
    strings(bus["reads"], frozenset({"own_panel_summary"}))
    strings(bus["writes"], frozenset({"own_wired_on_intensity"}))
    retention = object_fields(
        capabilities["retention"], {"media_disk_bytes", "media_lifetime_seconds"}
    )
    integer(retention["media_disk_bytes"], 0, 0)
    integer(retention["media_lifetime_seconds"], 0, 0)
    return capabilities["display_takeover"] is True, hardware


def parse_manifest(raw: bytes, policy: ValidationPolicy = DEFAULT_POLICY) -> PluginManifest:
    document = object_fields(
        parse_document(raw),
        {
            "schema_version",
            "id",
            "version",
            "publisher",
            "artifact",
            "compatibility",
            "runtime",
            "capabilities",
            "replaces",
            "conflicts",
            "ownership",
            "health_profile",
        },
    )
    integer(document["schema_version"], 1, 1)
    plugin_id = _plugin_id(document["id"])
    artifact = object_fields(
        document["artifact"],
        {
            "url",
            "sha256",
            "size_bytes",
            "unpacked_bytes_max",
            "files_max",
        },
    )
    parsed_artifact = Artifact(
        https_url(artifact["url"], policy.origins),
        digest(artifact["sha256"]),
        integer(artifact["size_bytes"], 1, MAX_ARTIFACT_BYTES),
        integer(artifact["unpacked_bytes_max"], 1, MAX_UNPACKED_BYTES),
        integer(artifact["files_max"], 1, MAX_FILES),
    )
    compatibility = object_fields(
        document["compatibility"],
        {
            "architectures",
            "python",
            "firmware_profiles",
            "manager_api",
            "bridge_plugin_api",
        },
    )
    if not strings(compatibility["architectures"], frozenset({"armv7l", "aarch64"})):
        _fail()
    if compatibility["python"] != "3.10":
        _fail()
    firmware_profiles = strings(compatibility["firmware_profiles"], policy.firmware_profiles)
    if not firmware_profiles:
        _fail()
    integer(compatibility["manager_api"], 1, 1)
    integer(compatibility["bridge_plugin_api"], 1, 1)
    runtime = object_fields(document["runtime"], {"adapter", "entrypoint", "resources_profile"})
    _qualified(runtime["adapter"], policy.adapters)
    _qualified(runtime["resources_profile"], policy.resources_profiles)
    entrypoint = text(runtime["entrypoint"])
    path = PurePosixPath(entrypoint)
    if (
        not path.parts
        or path.is_absolute()
        or str(path) != entrypoint
        or ".." in path.parts
        or "\\" in entrypoint
        or any(re.fullmatch(r"[a-zA-Z0-9_.-]+", part) is None for part in path.parts)
    ):
        _fail()
    _qualified(document["health_profile"], policy.health_profiles)
    display_takeover, hardware = _capabilities(document["capabilities"], plugin_id, policy)
    for conflict in strings(document["conflicts"]):
        if _plugin_id(conflict) == plugin_id:
            _fail()
    ownership = object_fields(document["ownership"], {"surfaces", "topics"})
    surfaces = strings(
        ownership["surfaces"],
        frozenset(
            {
                "screen_power",
                "screen_brightness",
                "screen_idle",
                "screensaver",
                "gestures",
            }
        ),
    )
    strings(ownership["topics"], frozenset({f"plugins/{plugin_id}"}))
    replacements: list[Replacement] = []
    for item in sequence(document["replaces"]):
        replacement = object_fields(item, {"target", "kind", "identity", "firmware_adapter"})
        if replacement["kind"] != "systemd":
            _fail()
        replacements.append(
            Replacement(
                identifier(replacement["target"]),
                "systemd",
                text(replacement["identity"]),
                identifier(replacement["firmware_adapter"]),
            )
        )
    if len(set(replacements)) != len(replacements):
        _fail()
    # Screen hardware and surfaces are owned only by a takeover that replaces a
    # stock owner, so disable, rollback and uninstall have a unit to hand back to.
    if display_takeover:
        if not replacements or "display" not in hardware or not surfaces:
            _fail()
    elif hardware or surfaces:
        _fail()
    result = PluginManifest(
        plugin_id,
        version(document["version"]),
        identifier(document["publisher"]),
        parsed_artifact,
        tuple(replacements),
        hashlib.sha256(raw).hexdigest(),
        raw,
        firmware_profiles,
    )
    guard_protected_core(result, policy)
    return result
