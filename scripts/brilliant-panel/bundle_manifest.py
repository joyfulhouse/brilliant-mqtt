#!/usr/bin/env python3
"""Emit deterministic, content-safe SHA-256 manifests for deployment parity gates."""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import sys
import tarfile
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

_BUFFER_SIZE = 1024 * 1024
_DIRECTORY_FLAGS = (
    os.O_RDONLY
    | getattr(os, "O_CLOEXEC", 0)
    | getattr(os, "O_DIRECTORY", 0)
    | getattr(os, "O_NOFOLLOW", 0)
)
_FILE_FLAGS = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
_GENERATED_RELEASE_FILES = frozenset({"brilliant-mqtt.env", "mqtt-ca.pem"})
CORE_TREES = {
    "bridge": ("app", "vendor"),
    "wifi_watchdog": ("wifi_watchdog/brilliant_wifi_watchdog",),
    "bus_watchdog": ("bus_watchdog/brilliant_bus_watchdog",),
}
_VERSION_PATTERN = re.compile(r"[0-9A-Za-z][0-9A-Za-z._+-]{0,127}")
_IDENTITY_LAYOUTS = ("payload-identities", "component-identities")
# Qualification policy travels with this helper, including when executed from stdin.
# Pinned to deploy/{service}{,-release}.service and panel_ops.render_env; parity-tested.
_STOCK_UNIT_DIGESTS = {
    "bridge": (
        "04e32ebf857c70bf06aa64efb0ba322937d96f15f686da20a7f52e8107d24e25",
        "3d23b0fe139c815e47fd169760af1c3a1fd55a0e4a237fb760b0f34bdc0d356c",
    ),
    "wifi_watchdog": (
        "29213506eccd36332feb07f64cd94df23e049eaceea6d8479625de3c4713a0ca",
        "092054695b3d69d3fa1301a02cd60085dda69802294078b2bb3eda70445bdbd2",
    ),
    "bus_watchdog": (
        "c919411e1f4960d4bebd50d9e35ac53c1b37bce2c106464ae1dda8f9105e7280",
        "fcce7d35c953ea491f4417c13cd4ce12e219e314659600cc54b0cc353fd424f3",
    ),
}
_STOCK_ENVIRONMENT_NAMES = frozenset(
    {
        "BRILLIANT_PANEL",
        "BRILLIANT_DEPLOYMENT_ID",
        "MQTT_HOST",
        "MQTT_PORT",
        "MQTT_USERNAME",
        "MQTT_PASSWORD",
        "MQTT_TLS_ENABLED",
        "MQTT_TLS_CA_FILE",
        "RETAINED_TOPICS_FILE",
        "MESH_PRIORITY",
        "SCENE_BRIDGE_ENABLED",
        "HOT_POLL_SECONDS",
        "RESYNC_SECONDS",
        "LOG_LEVEL",
    }
)
_SYSTEMD_SEARCH_PATHS = (
    "etc/systemd/system.control",
    "run/systemd/system.control",
    "run/systemd/transient",
    "run/systemd/generator.early",
    "etc/systemd/system",
    "etc/systemd/system.attached",
    "run/systemd/system",
    "run/systemd/system.attached",
    "run/systemd/generator",
    "usr/local/lib/systemd/system",
    "usr/lib/systemd/system",
    "lib/systemd/system",
    "run/systemd/generator.late",
)


class ManifestError(RuntimeError):
    """A stable manifest validation failure which never includes file content."""


@dataclass(frozen=True, slots=True)
class _PanelSelector:
    active_root: Path
    current_path: Path
    current_stat: os.stat_result
    current_target: str
    releases_path: Path
    releases_stat: os.stat_result


def _safe_name(name: str) -> bool:
    return (
        bool(name)
        and name.isascii()
        and all(character.isprintable() and character not in "\t\r\n" for character in name)
    )


def _validate_name(name: str) -> None:
    if not _safe_name(name):
        raise ManifestError("comparison tree contains an unsafe filename")


def _same_object(left: os.stat_result, right: os.stat_result) -> bool:
    return (
        left.st_dev,
        left.st_ino,
        stat.S_IFMT(left.st_mode),
    ) == (
        right.st_dev,
        right.st_ino,
        stat.S_IFMT(right.st_mode),
    )


def _same_stable_file(left: os.stat_result, right: os.stat_result) -> bool:
    return _same_object(left, right) and (
        left.st_size,
        left.st_mtime_ns,
        left.st_ctime_ns,
        left.st_nlink,
    ) == (
        right.st_size,
        right.st_mtime_ns,
        right.st_ctime_ns,
        right.st_nlink,
    )


def _same_stable_directory(left: os.stat_result, right: os.stat_result) -> bool:
    return _same_object(left, right) and (
        left.st_mtime_ns,
        left.st_ctime_ns,
        left.st_nlink,
    ) == (
        right.st_mtime_ns,
        right.st_ctime_ns,
        right.st_nlink,
    )


def _open_directory_path(path: Path, label: str) -> tuple[int, os.stat_result]:
    try:
        before = path.lstat()
        descriptor = os.open(path, _DIRECTORY_FLAGS)
    except OSError as error:
        raise ManifestError(f"{label} is unavailable ({type(error).__name__})") from None
    try:
        opened = os.fstat(descriptor)
    except OSError as error:
        os.close(descriptor)
        raise ManifestError(f"{label} is unreadable ({type(error).__name__})") from None
    if (
        stat.S_ISLNK(before.st_mode)
        or not stat.S_ISDIR(before.st_mode)
        or not stat.S_ISDIR(opened.st_mode)
        or not _same_object(before, opened)
    ):
        os.close(descriptor)
        raise ManifestError(f"{label} must be one stable, non-symlink directory")
    return descriptor, opened


def _verify_directory_path(
    path: Path,
    descriptor_stat: os.stat_result,
    label: str,
) -> None:
    try:
        current = path.lstat()
    except OSError as error:
        raise ManifestError(f"{label} changed ({type(error).__name__})") from None
    if (
        stat.S_ISLNK(current.st_mode)
        or not stat.S_ISDIR(current.st_mode)
        or not _same_stable_directory(descriptor_stat, current)
    ):
        raise ManifestError(f"{label} changed while hashing")


def _hash_file_at(parent_fd: int, name: str, logical_path: str) -> str:
    try:
        descriptor = os.open(name, _FILE_FLAGS, dir_fd=parent_fd)
    except OSError as error:
        raise ManifestError(
            f"file could not be opened safely: {logical_path} ({type(error).__name__})"
        ) from None
    digest = hashlib.sha256()
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode):
            raise ManifestError(f"non-regular entry rejected: {logical_path}")
        while chunk := os.read(descriptor, _BUFFER_SIZE):
            digest.update(chunk)
        after = os.fstat(descriptor)
        current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except ManifestError:
        raise
    except OSError as error:
        raise ManifestError(
            f"file could not be hashed: {logical_path} ({type(error).__name__})"
        ) from None
    finally:
        os.close(descriptor)
    if (
        stat.S_ISLNK(current.st_mode)
        or not stat.S_ISREG(current.st_mode)
        or not _same_stable_file(before, after)
        or not _same_stable_file(after, current)
    ):
        raise ManifestError(f"file changed while hashing: {logical_path}")
    return digest.hexdigest()


def _open_child_directory(
    parent_fd: int,
    name: str,
    logical_path: str,
    observed: os.stat_result,
) -> tuple[int, os.stat_result]:
    descriptor: int | None = None
    try:
        descriptor = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
        opened = os.fstat(descriptor)
    except OSError as error:
        if descriptor is not None:
            os.close(descriptor)
        raise ManifestError(
            f"directory could not be opened safely: {logical_path} ({type(error).__name__})"
        ) from None
    if not stat.S_ISDIR(opened.st_mode) or not _same_object(observed, opened):
        os.close(descriptor)
        raise ManifestError(f"directory changed while opening: {logical_path}")
    return descriptor, opened


def _verify_child_directory(
    parent_fd: int,
    name: str,
    logical_path: str,
    opened: os.stat_result,
) -> None:
    try:
        current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except OSError as error:
        raise ManifestError(
            f"directory changed while hashing: {logical_path} ({type(error).__name__})"
        ) from None
    if (
        stat.S_ISLNK(current.st_mode)
        or not stat.S_ISDIR(current.st_mode)
        or not _same_stable_directory(opened, current)
    ):
        raise ManifestError(f"directory changed while hashing: {logical_path}")


def _scan_directory_fd(
    descriptor: int,
    prefix: str,
    *,
    excluded_tree: bool,
    exclude_generated: bool,
    output: dict[str, str],
) -> None:
    try:
        names = sorted(entry.name for entry in os.scandir(descriptor))
    except OSError as error:
        raise ManifestError(
            f"comparison directory is unreadable ({type(error).__name__})"
        ) from None
    for name in names:
        _validate_name(name)
        logical_path = f"{prefix}/{name}" if prefix else name
        try:
            observed = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
        except OSError as error:
            raise ManifestError(
                f"comparison entry is unreadable ({type(error).__name__})"
            ) from None
        if stat.S_ISLNK(observed.st_mode):
            raise ManifestError(f"symlink rejected: {logical_path}")
        if stat.S_ISDIR(observed.st_mode):
            child_fd, child_opened = _open_child_directory(
                descriptor,
                name,
                logical_path,
                observed,
            )
            try:
                _scan_directory_fd(
                    child_fd,
                    logical_path,
                    excluded_tree=excluded_tree or name == "__pycache__",
                    exclude_generated=exclude_generated,
                    output=output,
                )
                try:
                    child_after = os.fstat(child_fd)
                except OSError as error:
                    raise ManifestError(
                        f"directory became unreadable: {logical_path} ({type(error).__name__})"
                    ) from None
            finally:
                os.close(child_fd)
            if not _same_stable_directory(child_opened, child_after):
                raise ManifestError(f"directory changed while hashing: {logical_path}")
            _verify_child_directory(
                descriptor,
                name,
                logical_path,
                child_opened,
            )
            continue
        if not stat.S_ISREG(observed.st_mode):
            raise ManifestError(f"non-regular entry rejected: {logical_path}")
        excluded = (
            excluded_tree
            or Path(name).suffix in {".pyc", ".pyo"}
            or exclude_generated
            and not prefix
            and name in _GENERATED_RELEASE_FILES
        )
        if excluded:
            continue
        if logical_path in output:
            raise ManifestError(f"duplicate logical path: {logical_path}")
        output[logical_path] = _hash_file_at(descriptor, name, logical_path)


def _scan_tree(path: Path, label: str, *, exclude_generated: bool = False) -> dict[str, str]:
    descriptor, opened = _open_directory_path(path, label)
    output: dict[str, str] = {}
    try:
        _scan_directory_fd(
            descriptor,
            "",
            excluded_tree=False,
            exclude_generated=exclude_generated,
            output=output,
        )
        try:
            after = os.fstat(descriptor)
        except OSError as error:
            raise ManifestError(f"{label} became unreadable ({type(error).__name__})") from None
    finally:
        os.close(descriptor)
    if not _same_stable_directory(opened, after):
        raise ManifestError(f"{label} changed while hashing")
    _verify_directory_path(path, opened, label)
    return output


def _hash_required_path(path: Path, logical_path: str) -> str:
    _validate_name(path.name)
    parent_fd, parent_opened = _open_directory_path(
        path.parent,
        f"parent of {logical_path}",
    )
    try:
        digest = _hash_file_at(parent_fd, path.name, logical_path)
        try:
            parent_after = os.fstat(parent_fd)
        except OSError as error:
            raise ManifestError(
                f"parent of {logical_path} became unreadable ({type(error).__name__})"
            ) from None
    finally:
        os.close(parent_fd)
    if not _same_stable_directory(parent_opened, parent_after):
        raise ManifestError(f"parent of {logical_path} changed while hashing")
    _verify_directory_path(path.parent, parent_opened, f"parent of {logical_path}")
    return digest


def _add_alias(manifest: dict[str, str], logical_path: str, digest: str) -> None:
    if logical_path in manifest:
        raise ManifestError(f"duplicate logical path: {logical_path}")
    manifest[logical_path] = digest


def _payload_release_manifest(root: Path) -> dict[str, str]:
    release_ordinal(root)
    manifest = _scan_tree(root, "payload release root")
    required = {
        "VERSION",
        "brilliant-mqtt-release.service",
        "brilliant-wifi-watchdog-release.service",
        "brilliant-bus-watchdog-release.service",
    }
    missing = required - manifest.keys()
    if missing:
        raise ManifestError("payload release is missing required files")
    _add_alias(manifest, "installed/VERSION", manifest["VERSION"])
    _add_alias(
        manifest,
        "installed/brilliant-mqtt.service",
        manifest["brilliant-mqtt-release.service"],
    )
    _add_alias(
        manifest,
        "installed/brilliant-wifi-watchdog.service",
        manifest["brilliant-wifi-watchdog-release.service"],
    )
    _add_alias(
        manifest,
        "installed/brilliant-bus-watchdog.service",
        manifest["brilliant-bus-watchdog-release.service"],
    )
    return manifest


def release_ordinal(root: Path) -> int | None:
    """Read reviewed release metadata; absence is unknown, never ordinal zero."""
    path = root / "RELEASE_ORDINAL"
    if not path.exists():
        return None
    _hash_required_path(path, "RELEASE_ORDINAL")
    try:
        value = path.read_text(encoding="ascii").strip()
    except UnicodeDecodeError:
        raise ManifestError("invalid release_ordinal") from None
    if re.fullmatch(r"[1-9][0-9]{0,15}", value) is None:
        raise ManifestError("invalid release_ordinal")
    return int(value)


def code_digest(root: Path, component: str) -> str | None:
    """Hash canonical code paths, independent of selectors and generated config.

    Each separately selectable core component has its own installed record. The
    release ordinal is authority metadata, not code: adding it cannot turn equal
    incumbent bytes into a different release or invent an incumbent ordering.
    """
    trees = CORE_TREES[component]
    if not any(os.path.lexists(root / tree) for tree in trees):
        return None
    manifest: dict[str, str] = {}
    for tree in trees:
        manifest.update(
            (f"{tree}/{path}", digest)
            for path, digest in _scan_tree(root / tree, "core code tree").items()
        )
    wire = "".join(f"{path}\t{manifest[path]}\n" for path in sorted(manifest))
    return hashlib.sha256(wire.encode()).hexdigest()


def private_record(
    root: Path, name: str, value: dict[str, object] | None = None, *, exclusive: bool = False
) -> dict[str, object] | None:
    """Read or durably publish a bounded root-private identity/audit record."""
    if re.fullmatch(r"[a-z0-9_-]+", name) is None:
        raise ManifestError("invalid identity record name")
    directory = root / ".release-identities"
    if not directory.exists() and value is None:
        return None
    if value is not None:
        # Only a publish may create the store; reads never write.
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory_fd, _ = _open_directory_path(directory, "identity store")
    try:
        if stat.S_IMODE(os.fstat(directory_fd).st_mode) != 0o700:
            raise ManifestError("identity store must be private")
        filename = name + ".json"
        if value is None:
            try:
                descriptor = os.open(filename, _FILE_FLAGS, dir_fd=directory_fd)
            except FileNotFoundError:
                return None
            with os.fdopen(descriptor, "rb") as source:
                metadata = os.fstat(source.fileno())
                if not stat.S_ISREG(metadata.st_mode) or stat.S_IMODE(metadata.st_mode) != 0o600:
                    raise ManifestError("identity record must be private")
                data = source.read(16385)
            if len(data) > 16384:
                raise ManifestError("identity record too large")
            parsed: object = json.loads(data)
            if not isinstance(parsed, dict):
                raise ManifestError("invalid identity record")
            return dict(parsed)
        data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        if len(data) > 16384:
            raise ManifestError("identity record too large")
        descriptor, temporary = tempfile.mkstemp(prefix=".identity-", dir=directory)
        try:
            with os.fdopen(descriptor, "wb") as target:
                target.write(data)
                target.flush()
                os.fsync(target.fileno())
            if exclusive:
                os.link(temporary, directory / filename, follow_symlinks=False)
            else:
                os.replace(temporary, directory / filename)
            os.fsync(directory_fd)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return value
    finally:
        os.close(directory_fd)


def _reject_unit_dropins(unit: Path) -> None:
    """Do not claim effective selection without evaluating systemd overrides."""
    names = [unit.name + ".d", "service.d"]
    # systemd also applies type-wide and dash-prefix overrides to these services.
    names.extend(
        unit.stem[: index + 1] + ".service.d"
        for index, character in enumerate(unit.stem)
        if character == "-"
    )
    for name in names:
        directory = unit.parent / name
        if not os.path.lexists(directory):
            continue
        if directory.is_symlink() or not directory.is_dir():
            raise ManifestError("unhandled installed unit drop-ins")
        with os.scandir(directory) as entries:
            if any(entry.name.endswith(".conf") for entry in entries):
                raise ManifestError("unhandled installed unit drop-ins")


def _unit_selects_release(unit: Path) -> bool:
    """Require one layout in the service's code-bearing directives."""
    directives: dict[str, list[str]] = {}
    section = ""
    pending = ""
    for raw in unit.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        line = pending + line
        if line.endswith("\\"):
            pending = line[:-1] + " "
            continue
        pending = ""
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1]
            continue
        key, separator, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if section != "Service" or not separator:
            continue
        if key not in ("Environment", "WorkingDirectory", "ExecStart"):
            continue
        if not value or key == "WorkingDirectory":
            directives[key] = []
        if value:
            directives.setdefault(key, []).append(value)
    if pending:
        raise ManifestError("ambiguous installed code selection")
    layouts: set[bool] = set()
    for key, values in directives.items():
        for value in values:
            try:
                words = shlex.split(value)
            except ValueError:
                raise ManifestError("ambiguous installed code selection") from None
            if key == "Environment":
                words = [word.partition("=")[2] for word in words if word.startswith("PYTHONPATH=")]
            for word in words:
                for match in re.finditer(
                    r"/var/brilliant-mqtt/(current/)?(?:app|vendor|wifi_watchdog|bus_watchdog)"
                    r"(?=/|:|$)",
                    word,
                ):
                    layouts.add(match.group(1) is not None)
    if len(layouts) != 1:
        raise ManifestError("ambiguous installed code selection")
    return layouts.pop()


def installed_identities(
    root: Path,
    unit_root: Path = Path("/etc/systemd/system"),
    env_path: Path = Path("/etc/brilliant-mqtt.env"),
    *,
    persist: bool = True,
    components: list[str] | None = None,
    enroll: bool = True,
) -> dict[str, dict[str, object] | None]:
    """Hash the live selection and enroll legacy installs without claiming age.

    ``persist=False`` is the strictly read-only view used for qualification over
    SSH: existing records are consulted but nothing is created, updated or made.
    Admission probes use enroll=False to keep the live admission selection
    semantics without writing records before a retry.
    Only the qualification view may limit its scan to selected components; mutating callers
    always validate every core component.
    """
    if components is not None and persist:
        raise ManifestError("component selection requires persist=False")
    selected = list(CORE_TREES) if components is None else components
    if any(component not in CORE_TREES for component in selected):
        raise ManifestError("unknown installed component")
    selector = _panel_release_selector(root) if os.path.lexists(root / "current") else None
    output: dict[str, dict[str, object] | None] = {}
    deployment_id = None
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            if line.startswith("BRILLIANT_DEPLOYMENT_ID="):
                deployment_id = line.partition("=")[2].strip('"')
                if re.fullmatch(r"[0-9A-Za-z_-]{1,128}", deployment_id) is None:
                    raise ManifestError("invalid installed deployment identity")
    for component in CORE_TREES:
        if component not in selected:
            continue
        service = (
            "brilliant-mqtt"
            if component == "bridge"
            else "brilliant-" + component.replace("_", "-")
        )
        unit = unit_root / (service + ".service")
        staged_directory = root / ("system" if component == "bridge" else component)
        selected_release = selector is not None
        if persist:
            # Preserve release admission's historical staged fallback and layout heuristic.
            if not unit.exists():
                unit = staged_directory / unit.name
            if selected_release and unit.exists():
                selected_release = b"/var/brilliant-mqtt/current/" in unit.read_bytes()
        else:
            # Qualification also checks installed overrides when using a staged base.
            _reject_unit_dropins(unit)
            if not os.path.lexists(unit):
                unit = staged_directory / unit.name
                _reject_unit_dropins(unit)
            if os.path.lexists(unit):
                selected_release = _unit_selects_release(unit)
                if selected_release and selector is None:
                    raise ManifestError("installed release selector is missing")
        bridge = output.get("bridge")
        if component != "bridge" and not os.path.lexists(unit) and bridge is not None:
            # An update leaves the old release link behind. A watchdog without a
            # unit follows the bridge, not a release that nothing runs.
            selected_release = selected_release and bridge["layout"] == "release_link"
        active_root = selector.active_root if selector is not None and selected_release else root
        digest = code_digest(active_root, component)
        previous = private_record(root, component)
        if digest is None:
            # Turning a watchdog off removes its unit and code, but not its record.
            if previous is not None and (component == "bridge" or os.path.lexists(unit)):
                raise ManifestError("recorded installed code is missing")
            output[component] = None
            continue
        layout = "release_link" if selected_release else "legacy_fixed"
        version_path = (
            active_root / "VERSION"
            if selected_release or component == "bridge"
            else active_root / component / "VERSION"
        )
        version = version_path.read_text().strip() if version_path.exists() else "unknown"
        if component != "bridge" and not selected_release and not version_path.exists():
            bridge_version = bridge.get("version") if bridge is not None else None
            legacy_bridge = bridge is not None and bridge.get("layout") == "legacy_fixed"
            if (
                "bridge" not in selected
                and selector is None
                and any(os.path.lexists(root / tree) for tree in CORE_TREES["bridge"])
                and (root / "VERSION").exists()
            ):
                bridge_version = (root / "VERSION").read_text().strip()
                legacy_bridge = True
            match = (
                re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", bridge_version)
                if legacy_bridge and isinstance(bridge_version, str)
                else None
            )
            if match is not None and tuple(int(part) for part in match.groups()) < (0, 11, 0):
                version = match.group(0)
            elif (
                previous is not None
                and isinstance(previous.get("version"), str)
                and all(
                    previous.get(key) == value
                    for key, value in (("digest", digest), ("layout", layout))
                )
            ):
                # An update replaces the bridge first. Unchanged watchdog code keeps
                # the version recorded before the bridge moved on.
                version = str(previous.get("version"))
        if _VERSION_PATTERN.fullmatch(version) is None:
            raise ManifestError("invalid installed version")
        identity: dict[str, object] = {
            "version": version,
            "release_ordinal": None,
            "digest": digest,
            "deployment_id": deployment_id,
            "layout": layout,
        }
        if previous is not None and all(
            previous.get(key) == identity[key] for key in ("digest", "layout")
        ):
            identity["release_ordinal"] = previous.get("release_ordinal")
        if persist and enroll and previous != identity:
            private_record(root, component, identity)
        output[component] = identity
    if selector is not None:
        _verify_panel_selector(selector)
    return output


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, _DIRECTORY_FLAGS)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _baseline_roots(root: Path) -> list[Path]:
    return [
        *(
            root / name
            for name in (
                "app",
                "vendor",
                "wifi_watchdog",
                "bus_watchdog",
                "VERSION",
                "RELEASE_ORDINAL",
                "tls",
                "system",
            )
        ),
        *(root / ".release-identities" / (name + ".json") for name in CORE_TREES),
        Path("/etc/brilliant-mqtt.env"),
        *(
            Path("/etc/systemd/system") / (name + ".service")
            for name in (
                "brilliant-mqtt",
                "brilliant-wifi-watchdog",
                "brilliant-bus-watchdog",
            )
        ),
    ]


def _baseline_ca_fallback(root: Path, release: Path | None) -> list[Path]:
    environment = Path("/etc/brilliant-mqtt.env")
    if not environment.exists():
        return []
    assignments = [
        line.partition("=")[2].strip().strip('"')
        for line in environment.read_text().splitlines()
        if line.partition("=")[0].strip() == "MQTT_TLS_CA_FILE"
    ]
    if not assignments:
        return []
    if len(assignments) != 1:
        raise ManifestError("baseline_ca_invalid")
    path = Path(assignments[0])
    if not path.is_file() or path.is_symlink():
        raise ManifestError("baseline_ca_missing")
    if path.parent == root / "tls" or release is not None and path == release / "mqtt-ca.pem":
        return []
    if (
        re.fullmatch(
            re.escape(str(root)) + r"/releases/[0-9A-Za-z._+-]+--[0-9a-f]{32}/mqtt-ca.pem",
            str(path),
        )
        is None
    ):
        raise ManifestError("baseline_ca_invalid")
    return [path]


def _baseline_inventory(
    roots: list[Path],
    maximum_bytes: int,
    maximum_entries: int,
    deadline: float,
) -> dict[str, dict[str, object]]:
    """Bound traversal before reading bytes; reject links/devices and racing files."""
    pending = list(roots)
    entries: dict[str, dict[str, object]] = {}
    size = 0
    while pending:
        path = pending.pop()
        if time.monotonic() >= deadline or len(entries) >= maximum_entries:
            raise ManifestError("baseline_capture_bound")
        if not os.path.lexists(path):
            entries[str(path)] = {"kind": "absent"}
            continue
        metadata = path.lstat()
        mode = stat.S_IMODE(metadata.st_mode)
        if stat.S_ISDIR(metadata.st_mode):
            entries[str(path)] = {"kind": "directory", "mode": mode}
            with os.scandir(path) as children:
                for child in children:
                    if child.name == ".rollback-retained":
                        continue
                    pending.append(Path(child.path))
                    if len(entries) + len(pending) > maximum_entries:
                        raise ManifestError("baseline_capture_bound")
        elif stat.S_ISREG(metadata.st_mode) and metadata.st_nlink == 1:
            size += metadata.st_size
            if size > maximum_bytes:
                raise ManifestError("baseline_capture_bound")
            parent = os.open(path.parent, _DIRECTORY_FLAGS)
            try:
                digest = _hash_file_at(parent, path.name, "baseline file")
            finally:
                os.close(parent)
            entries[str(path)] = {
                "kind": "file",
                "mode": mode,
                "size": metadata.st_size,
                "digest": digest,
            }
        else:
            raise ManifestError("baseline_unsafe_tree")
    return entries


def capture_baseline(
    root: Path,
    identifier: str,
    *,
    maximum_bytes: int = 32 * 1024 * 1024,
    maximum_entries: int = 4096,
    capture_seconds: int = 120,
    free_reserve: int = 32 * 1024 * 1024,
) -> dict[str, object]:
    """Publish one bounded complete archive and/or immutable release reference."""
    if re.fullmatch(r"[0-9a-f]{32}", identifier) is None:
        raise ManifestError("baseline_invalid")
    deadline = time.monotonic() + capture_seconds
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    identities = installed_identities(root)
    for component, identity in identities.items():
        service = (
            "brilliant-mqtt"
            if component == "bridge"
            else "brilliant-" + component.replace("_", "-")
        )
        unit = service + ".service"
        staged = root / ("system" if component == "bridge" else component) / unit
        if identity is None and (staged.exists() or (Path("/etc/systemd/system") / unit).exists()):
            raise ManifestError("baseline_code_missing")
    bridge = identities["bridge"]
    release: Path | None = None
    if any(
        identity is not None and identity["layout"] == "release_link"
        for identity in identities.values()
    ):
        release = _panel_release_selector(root).active_root
    source = release if bridge is not None and bridge["layout"] == "release_link" else root
    if source is None:
        raise ManifestError("baseline_code_missing")
    if bridge is not None:
        config = source / "app/brilliant_mqtt/config.py"
        main = source / "app/brilliant_mqtt/__main__.py"
        if (
            not config.is_file()
            or not main.is_file()
            or b"BRILLIANT_DEPLOYMENT_ID" not in config.read_bytes()
            or b'"deployment_id"' not in main.read_bytes()
            or b"settings.deployment_id" not in main.read_bytes()
        ):
            raise ManifestError("baseline_correlation_unsupported")
    elif any(path.exists() for path in _baseline_roots(root)):
        raise ManifestError("baseline_code_missing")
    roots = _baseline_roots(root) + _baseline_ca_fallback(root, release)
    # Fixed trees may still be independently selected companions. Preserve those
    # once; the immutable release itself is verified and pinned, never copied.
    files = _baseline_inventory(roots, maximum_bytes, maximum_entries, deadline)
    pinned = (
        _baseline_inventory([release], maximum_bytes, maximum_entries, deadline)
        if release is not None
        else {}
    )
    combined = list(files.values()) + list(pinned.values())
    expanded = sum(size for item in combined if isinstance(size := item.get("size"), int))
    if expanded > maximum_bytes or len(combined) > maximum_entries:
        raise ManifestError("baseline_capture_bound")
    archive_budget = expanded + len(files) * 2048 + 10240
    if shutil.disk_usage(root).free < archive_budget + free_reserve:
        raise ManifestError("baseline_space_insufficient")
    parent = root / ".rollback"
    parent.mkdir(mode=0o700, exist_ok=True)
    if parent.is_symlink():
        raise ManifestError("baseline_unsafe_tree")
    parent.chmod(0o700)
    _sync_directory(root)
    temporary = parent / ("." + identifier + ".tmp")
    destination = parent / identifier
    temporary.mkdir(mode=0o700)
    try:
        archive = temporary / "baseline.tar"
        with tarfile.open(archive, "w") as output:
            for name, metadata in sorted(files.items()):
                if time.monotonic() >= deadline:
                    raise ManifestError("baseline_capture_bound")
                if metadata["kind"] != "absent":
                    output.add(name, arcname=name.lstrip("/"), recursive=False)
        archive.chmod(0o600)
        if files != _baseline_inventory(roots, maximum_bytes, maximum_entries, deadline):
            raise ManifestError("baseline_changed")
        if release is not None:
            if pinned != _baseline_inventory([release], maximum_bytes, maximum_entries, deadline):
                raise ManifestError("baseline_changed")
            marker = release / ".rollback-retained"
            if marker.exists():
                stranded = marker.read_text()
                if (
                    marker.is_symlink()
                    or re.fullmatch(r"[0-9a-f]{32}", stranded) is None
                    or os.path.lexists(parent / stranded)
                    or os.path.lexists(parent / ("." + stranded + ".finalizing"))
                ):
                    raise ManifestError("baseline_already_retained")
                # A pin without published completion never authorized mutation.
                # Reconcile only that exact abandoned capture under the panel lock.
                partial = parent / ("." + stranded + ".tmp")
                if partial.exists():
                    shutil.rmtree(partial)
                marker.unlink()
                _sync_directory(parent)
                _sync_directory(release)
            pending_marker = temporary / "release-pin"
            with pending_marker.open("x") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write(identifier)
                stream.flush()
                os.fsync(stream.fileno())
            # Publish a complete identifier without replacing an existing pin.
            os.link(pending_marker, marker, follow_symlinks=False)
            pending_marker.unlink()
            _sync_directory(release)
        with archive.open("rb") as stream:
            archive_digest = hashlib.sha256(stream.read()).hexdigest()
            os.fsync(stream.fileno())
        manifest = {
            "identifier": identifier,
            "files": files,
            "roots": [str(path) for path in roots],
            "release_target": str(release) if release else None,
            "pinned": pinned,
            "archive_digest": archive_digest,
            "identities": identities,
            "limits": {
                "maximum_bytes": maximum_bytes,
                "maximum_entries": maximum_entries,
                "capture_seconds": capture_seconds,
            },
        }
        encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        complete = temporary / "complete.json"
        with complete.open("wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        _sync_directory(temporary)
        os.rename(temporary, destination)
        _sync_directory(parent)
        return {
            "identifier": identifier,
            "digest": hashlib.sha256(encoded).hexdigest(),
            "identities": identities,
        }
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)


def baseline_action(root: Path, identifier: str, digest: str, action: str) -> None:
    """Verify before restoring; replay safely after interruption; finalize explicitly."""
    if re.fullmatch(r"[0-9a-f]{32}", identifier) is None:
        raise ManifestError("baseline_invalid")
    directory = root / ".rollback" / identifier
    retired = directory.with_name("." + identifier + ".finalizing")
    if action == "finalize" and not directory.exists():
        if retired.exists():
            shutil.rmtree(retired)
            _sync_directory(retired.parent)
        return
    encoded = (directory / "complete.json").read_bytes()
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise ManifestError("baseline_digest_mismatch")
    manifest = json.loads(encoded)
    limits = manifest["limits"]
    maximum_bytes = limits["maximum_bytes"]
    maximum_entries = limits["maximum_entries"]
    deadline = time.monotonic() + limits["capture_seconds"]
    release = Path(manifest["release_target"]) if manifest["release_target"] else None
    if action == "finalize":
        if release is not None:
            # Only this baseline's own regular-file pin; never another capture's.
            pin = release / ".rollback-retained"
            try:
                descriptor = os.open(pin, _FILE_FLAGS | os.O_NONBLOCK)
            except OSError as error:
                if error.errno not in (errno.ENOENT, errno.ELOOP):
                    raise
            else:
                try:
                    metadata = os.fstat(descriptor)
                    if (
                        stat.S_ISREG(metadata.st_mode)
                        and os.read(descriptor, 33) == identifier.encode("ascii")
                        and os.path.samestat(pin.lstat(), metadata)
                    ):
                        pin.unlink()
                finally:
                    os.close(descriptor)
            _sync_directory(release)
        # Publish deletion intent on-panel too, so a lost complete.json during
        # recursive removal cannot make a durable FINALIZING record unreplayable.
        os.rename(directory, retired)
        _sync_directory(directory.parent)
        directory = retired
        shutil.rmtree(directory)
        _sync_directory(directory.parent)
        return
    if release is not None:
        observed = _baseline_inventory([release], maximum_bytes, maximum_entries, deadline)
        if observed != manifest["pinned"] or not (release / ".rollback-retained").is_file():
            raise ManifestError("baseline_pinned_release_changed")
    archive = directory / "baseline.tar"
    if hashlib.sha256(archive.read_bytes()).hexdigest() != manifest["archive_digest"]:
        raise ManifestError("baseline_archive_changed")
    if action == "verify":
        return
    roots = [Path(name) for name in manifest["roots"]]
    expected_roots = _baseline_roots(root)
    extras = roots[len(expected_roots) :]
    if (
        roots[: len(expected_roots)] != expected_roots
        or len(extras) > 1
        or any(
            re.fullmatch(
                re.escape(str(root)) + r"/releases/[0-9A-Za-z._+-]+--[0-9a-f]{32}/mqtt-ca.pem",
                str(path),
            )
            is None
            for path in extras
        )
    ):
        raise ManifestError("baseline_invalid")
    if action == "check_restored":
        if (
            _baseline_inventory(roots, maximum_bytes, maximum_entries, deadline)
            != manifest["files"]
        ):
            raise ManifestError("baseline_restore_mismatch")
        return
    if action != "restore":
        raise ManifestError("baseline_invalid")
    extracted = directory / "restore.tmp"
    if extracted.exists():
        shutil.rmtree(extracted)
    extracted.mkdir(mode=0o700)
    with tarfile.open(archive) as source:
        for member in source.getmembers():
            if (
                "/" + member.name not in manifest["files"]
                or not (member.isfile() or member.isdir())
                or ".." in Path(member.name).parts
                or member.name.startswith("/")
            ):
                raise ManifestError("baseline_archive_unsafe")
        source.extractall(extracted)
    for path in roots:
        metadata = manifest["files"][str(path)]
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_symlink():
            raise ManifestError("baseline_restore_unsafe")
        temporary = path.with_name(path.name + ".restore-" + identifier)
        if temporary.exists():
            if temporary.is_dir():
                shutil.rmtree(temporary)
            else:
                temporary.unlink()
        if metadata["kind"] != "absent":
            original = extracted / str(path).lstrip("/")
            if original.is_dir():
                shutil.copytree(original, temporary)
            else:
                shutil.copy2(original, temporary)
            for entry in [temporary] if temporary.is_file() else temporary.rglob("*"):
                if entry.is_file():
                    with entry.open("rb") as stream:
                        os.fsync(stream.fileno())
        if path.is_dir():
            shutil.rmtree(path)
        if metadata["kind"] == "absent":
            path.unlink(missing_ok=True)
        else:
            os.replace(temporary, path)
        _sync_directory(path.parent)
    shutil.rmtree(extracted)
    baseline_action(root, identifier, digest, "check_restored")


def _verify_panel_selector(selector: _PanelSelector) -> None:
    try:
        current = selector.current_path.lstat()
        target = os.readlink(selector.current_path)
    except OSError as error:
        raise ManifestError(f"panel current selector changed ({type(error).__name__})") from None
    if (
        not stat.S_ISLNK(current.st_mode)
        or not _same_stable_file(selector.current_stat, current)
        or target != selector.current_target
    ):
        raise ManifestError("panel current selector changed while hashing")
    _verify_directory_path(
        selector.releases_path,
        selector.releases_stat,
        "panel releases directory",
    )


def _panel_release_selector(root: Path) -> _PanelSelector:
    root = Path(os.path.abspath(root))
    current = root / "current"
    releases = root / "releases"
    releases_fd, releases_opened = _open_directory_path(
        releases,
        "panel releases directory",
    )
    os.close(releases_fd)
    _verify_directory_path(releases, releases_opened, "panel releases directory")
    try:
        current_stat = current.lstat()
        current_target = os.readlink(current)
    except OSError as error:
        raise ManifestError(
            f"panel current selector is unavailable ({type(error).__name__})"
        ) from None
    if not stat.S_ISLNK(current_stat.st_mode):
        raise ManifestError("panel current selector must be a symlink")
    target_path = Path(current_target)
    if not target_path.is_absolute():
        target_path = current.parent / target_path
    active_root = Path(os.path.abspath(target_path))
    if active_root.parent != releases or active_root == releases:
        raise ManifestError("panel current selector must resolve to one direct release directory")
    _validate_name(active_root.name)
    selector = _PanelSelector(
        active_root=active_root,
        current_path=current,
        current_stat=current_stat,
        current_target=current_target,
        releases_path=releases,
        releases_stat=releases_opened,
    )
    try:
        _verify_panel_selector(selector)
    except ManifestError:
        raise ManifestError("panel current selector is unavailable") from None
    return selector


def _panel_release_manifest(
    root: Path,
    unit: Path,
    wifi_unit: Path,
    bus_unit: Path,
) -> dict[str, str]:
    selector = _panel_release_selector(root)
    manifest = _scan_tree(
        selector.active_root,
        "active panel release",
        exclude_generated=True,
    )
    _add_alias(
        manifest,
        "installed/VERSION",
        _hash_required_path(root / "VERSION", "installed/VERSION"),
    )
    _add_alias(
        manifest,
        "installed/brilliant-mqtt.service",
        _hash_required_path(unit, "installed/brilliant-mqtt.service"),
    )
    _add_alias(
        manifest,
        "installed/brilliant-wifi-watchdog.service",
        _hash_required_path(
            wifi_unit,
            "installed/brilliant-wifi-watchdog.service",
        ),
    )
    _add_alias(
        manifest,
        "installed/brilliant-bus-watchdog.service",
        _hash_required_path(
            bus_unit,
            "installed/brilliant-bus-watchdog.service",
        ),
    )
    _verify_panel_selector(selector)
    return manifest


def _candidate_version(root: Path) -> str:
    try:
        _hash_required_path(root / "VERSION", "VERSION")
        version = (root / "VERSION").read_text(encoding="ascii").strip()
    except (OSError, UnicodeDecodeError, ManifestError):
        raise ManifestError("invalid candidate version") from None
    if _VERSION_PATTERN.fullmatch(version) is None:
        raise ManifestError("invalid candidate version")
    return version


def _payload_identities(root: Path, components: list[str]) -> list[str]:
    ordinal = release_ordinal(root)
    if ordinal is None:
        raise ManifestError("payload release_ordinal is missing")
    version = _candidate_version(root)
    lines = []
    for component in components:
        digest = code_digest(root, component)
        if digest is None:
            raise ManifestError(f"payload component {component!r} is missing")
        lines.append(f"{component}\t{version}\t{ordinal}\t{digest}")
    return lines


def _normalized_unit(text: str) -> str:
    lines = []
    for raw in text.split("\n"):
        line = raw.strip(" \t\r")
        if not line or line.startswith(("#", ";")):
            continue
        key, separator, value = line.partition("=")
        lines.append(key.strip(" \t") + "=" + value.strip(" \t") if separator else line)
    return "\n".join(lines)


def _file_revision(metadata: os.stat_result) -> tuple[int, ...]:
    # Reads can update atime. Track replacements and edits without retaining env values.
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


@dataclass(frozen=True, slots=True)
class _SelectionEvidence:
    unit: tuple[int, ...]
    environment: tuple[int, ...]
    current: tuple[str, tuple[int, ...]] | None
    layout: str


def _qualification_file(path: Path) -> tuple[str, tuple[int, ...]]:
    parent, _ = _open_directory_path(path.parent, "qualification source")
    try:
        descriptor = os.open(path.name, _FILE_FLAGS | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    with os.fdopen(descriptor, "r", encoding="utf-8") as source:
        metadata = os.fstat(source.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 65536:
            raise ValueError("invalid qualification source")
        text = source.read(65537)
        if len(text) > 65536 or not _same_stable_file(metadata, os.fstat(source.fileno())):
            raise ValueError("invalid qualification source")
    return text, _file_revision(metadata)


def _stock_environment(text: str) -> bool:
    seen: set[str] = set()
    for raw in text.split("\n"):
        line = raw.strip(" \t\r")
        if not line or line.startswith(("#", ";")):
            continue
        key, separator, value = line.partition("=")
        key, value = key.strip(" \t"), value.strip(" \t")
        if not separator or key not in _STOCK_ENVIRONMENT_NAMES or key in seen:
            return False
        seen.add(key)
        # Accept the renderer's single-line quoted strings or simple bare values.
        if (
            re.fullmatch(r"""(?:"(?:[^"\\\x00-\x1f]|\\["\\])*"|[^\s"'\\\x00-\x1f]*)""", value)
            is None
        ):
            return False
    return True


def _selection_evidence(
    root: Path, component: str, unit_root: Path, env_path: Path | None
) -> _SelectionEvidence | str:
    """CLI-only proof; never infer effective systemd state from staged files."""
    if unit_root.parts[-3:] != ("etc", "systemd", "system"):
        return "systemd root unavailable"
    filesystem = unit_root.parents[2]
    service = (
        "brilliant-mqtt" if component == "bridge" else "brilliant-" + component.replace("_", "-")
    )
    unit = unit_root / (service + ".service")
    try:
        for relative in _SYSTEMD_SEARCH_PATHS:
            other = filesystem / relative / unit.name
            _reject_unit_dropins(other)
            if other != unit and os.path.lexists(other):
                return "additional unit source"
    except (OSError, ManifestError):
        return "unit drop-ins"
    if unit.is_symlink():
        return "unit alias"
    try:
        text, unit_revision = _qualification_file(unit)
        fingerprint = hashlib.sha256(_normalized_unit(text).encode()).hexdigest()
    except (OSError, ValueError, ManifestError):
        return "unit unavailable"
    templates = _STOCK_UNIT_DIGESTS[component]
    if fingerprint not in templates:
        return "unit template differs"
    try:
        selector = _panel_release_selector(root) if os.path.lexists(root / "current") else None
    except (OSError, ValueError, ManifestError):
        return "release selector unavailable"
    if fingerprint == templates[1] and selector is None:
        return "release selector unavailable"
    # --env maps the one stock EnvironmentFile for disposable/off-device images.
    if env_path is None or env_path == Path("/etc/brilliant-mqtt.env"):
        env_path = filesystem / "etc/brilliant-mqtt.env"
    try:
        environment, env_revision = _qualification_file(env_path)
    except (OSError, ValueError, ManifestError):
        return "environment unreadable"
    if not _stock_environment(environment):
        return "environment schema"
    return _SelectionEvidence(
        unit_revision,
        env_revision,
        (selector.current_target, _file_revision(selector.current_stat)) if selector else None,
        "release_link" if fingerprint == templates[1] else "legacy_fixed",
    )


class _IdentityOverrides(TypedDict, total=False):
    unit_root: Path
    env_path: Path


def _component_identities(
    root: Path,
    components: list[str],
    overrides: _IdentityOverrides,
) -> list[str]:
    if not os.path.isdir(root):
        raise ManifestError("installed root is unavailable")
    unit_root = overrides.get("unit_root", Path("/etc/systemd/system"))

    def evidence(component: str) -> _SelectionEvidence | str:
        return _selection_evidence(root, component, unit_root, overrides.get("env_path"))

    selections = {component: evidence(component) for component in components}
    proven = [name for name, selection in selections.items() if not isinstance(selection, str)]
    scan_overrides = overrides.copy()
    if (
        unit_root.parts[-3:] == ("etc", "systemd", "system")
        and unit_root.parents[2] != Path("/")
        and overrides.get("env_path", Path("/etc/brilliant-mqtt.env"))
        == Path("/etc/brilliant-mqtt.env")
    ):
        scan_overrides["env_path"] = unit_root.parents[2] / "etc/brilliant-mqtt.env"
    identities: dict[str, dict[str, object] | None] = {}
    while proven:
        # Bracket the entire identity scan, including the last ordinal read. A
        # deployment may even replace one valid stock configuration with another.
        try:
            identities = installed_identities(
                root, persist=False, components=proven, **scan_overrides
            )
        except (ManifestError, OSError, ValueError, RecursionError) as error:
            # A changed unit or selector can interrupt the scan itself. Retry only
            # unaffected components, and never suppress errors on a stable selection.
            changed = [name for name in proven if evidence(name) != selections[name]]
            if not changed:
                if isinstance(error, ManifestError):
                    raise
                raise ManifestError(
                    f"installed identity unreadable ({type(error).__name__})"
                ) from None
            for name in changed:
                selections[name] = "selection changed"
            proven = [name for name in proven if name not in changed]
        else:
            break
    lines = []
    for component in components:
        selection = selections[component]
        identity = identities.get(component)
        if isinstance(selection, str):
            reason = selection
        elif evidence(component) != selection or (
            identity is not None and identity["layout"] != selection.layout
        ):
            reason = "selection changed"
        else:
            reason = None
        if reason is not None:
            lines.append(f"{component}\tunknown")
            print(f"bundle-manifest: {component} selection unproven ({reason})", file=sys.stderr)
            continue
        if identity is None:
            lines.append(f"{component}\tmissing")
            continue
        ordinal = identity["release_ordinal"]
        shown = str(ordinal) if type(ordinal) is int and ordinal > 0 else "unknown"
        lines.append(
            f"{component}\t{identity['version']}\t{shown}\t{identity['digest']}"
            f"\t{identity['layout']}"
        )
    return lines


def _identity_lines(
    layout: str,
    root: Path,
    components: list[str] | None,
    unit_root: Path | None,
    env_path: Path | None,
) -> list[str]:
    if layout == "payload-identities" and (unit_root is not None or env_path is not None):
        raise ManifestError("--unit-root and --env are valid only for component-identities")
    if not components:
        raise ManifestError(f"--component is required for {layout}")
    seen: set[str] = set()
    for component in components:
        if component in seen:
            raise ManifestError(f"duplicate --component {component!r}")
        if component not in CORE_TREES:
            raise ManifestError(f"unknown component {component!r}")
        seen.add(component)
    if layout == "payload-identities":
        return _payload_identities(root, components)
    overrides: _IdentityOverrides = {}
    if unit_root is not None:
        overrides["unit_root"] = unit_root
    if env_path is not None:
        overrides["env_path"] = env_path
    return _component_identities(root, components, overrides)


def build_manifest(
    layout: str,
    root: Path,
    unit: Path | None = None,
    wifi_unit: Path | None = None,
    bus_unit: Path | None = None,
    *,
    components: list[str] | None = None,
    unit_root: Path | None = None,
    env_path: Path | None = None,
) -> list[str]:
    if layout in _IDENTITY_LAYOUTS:
        if any(value is not None for value in (unit, wifi_unit, bus_unit)):
            raise ManifestError("unit arguments are valid only for panel-release")
        return _identity_lines(layout, root, components, unit_root, env_path)
    if any(value is not None for value in (components, unit_root, env_path)):
        raise ManifestError(
            "--component, --unit-root, and --env are valid only for identity layouts"
        )
    if layout == "integration":
        if any(value is not None for value in (unit, wifi_unit, bus_unit)):
            raise ManifestError("unit arguments are valid only for panel-release")
        manifest = _scan_tree(root, "integration root")
    elif layout == "payload-release":
        if any(value is not None for value in (unit, wifi_unit, bus_unit)):
            raise ManifestError("unit arguments are valid only for panel-release")
        manifest = _payload_release_manifest(root)
    elif layout == "panel-release":
        if unit is None or wifi_unit is None or bus_unit is None:
            raise ManifestError(
                "--unit, --wifi-unit, and --bus-unit are required for panel-release"
            )
        manifest = _panel_release_manifest(root, unit, wifi_unit, bus_unit)
    else:
        raise ManifestError("unsupported layout")
    return [f"{path}\t{manifest[path]}" for path in sorted(manifest)]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bundle-manifest",
        description=("Emit <logical-path><TAB><sha256> without file contents or host metadata."),
    )
    parser.add_argument(
        "layout",
        choices=("integration", "payload-release", "panel-release", *_IDENTITY_LAYOUTS),
    )
    parser.add_argument("root", type=Path)
    parser.add_argument("--unit", type=Path)
    parser.add_argument("--wifi-unit", type=Path)
    parser.add_argument("--bus-unit", type=Path)
    parser.add_argument(
        "--component",
        action="append",
        dest="components",
        help="identity layouts: a core component to report (repeatable, ordered)",
    )
    parser.add_argument(
        "--unit-root",
        type=Path,
        help="component-identities: systemd unit directory override",
    )
    parser.add_argument(
        "--env",
        type=Path,
        dest="env_path",
        help="component-identities: installed environment file override",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        lines = build_manifest(
            arguments.layout,
            arguments.root,
            arguments.unit,
            arguments.wifi_unit,
            arguments.bus_unit,
            components=arguments.components,
            unit_root=arguments.unit_root,
            env_path=arguments.env_path,
        )
    except ManifestError as error:
        print(f"bundle-manifest: {error}", file=sys.stderr)
        return 2
    for line in lines:
        print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
