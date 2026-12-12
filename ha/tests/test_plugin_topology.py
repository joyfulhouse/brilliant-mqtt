"""Typed stop-impact topology and per-unit replacement mutation scope (#283)."""

from typing import Any, cast

import pytest

from custom_components.brilliant_mqtt.plugin_manifest import (
    PluginValidationError,
    Replacement,
    UnitEdge,
    UnitTopology,
    parse_manifest,
)
from tests.test_plugin_manifest import encoded, manifest_document, policy

_UI = "switch_ui_app.service"
_ALLOWED = Replacement("stock_touchscreen", "systemd", _UI, "stock_ui_v1")


def _document() -> bytes:
    document: dict[str, Any] = manifest_document()
    document["replaces"] = [
        {
            "target": "stock_touchscreen",
            "kind": "systemd",
            "identity": _UI,
            "firmware_adapter": "stock_ui_v1",
        }
    ]
    return encoded(document)


def _parse(*nodes: UnitTopology) -> tuple[Replacement, ...]:
    qualified = policy(replacement_allowlist=frozenset({_ALLOWED}), topology=nodes)
    return parse_manifest(_document(), qualified).replaces


def _refused(*nodes: UnitTopology) -> None:
    with pytest.raises(PluginValidationError):
        _parse(*nodes)


def _default_dependencies(
    *extra: UnitTopology, ui_edges: tuple[UnitEdge, ...] = ()
) -> tuple[UnitTopology, ...]:
    """Both units carry systemd default dependencies on the shared boot targets."""
    shared = (UnitEdge("requires", "basic.target"), UnitEdge("after", "basic.target"))
    return (
        UnitTopology("message_bus.service", edges=shared),
        UnitTopology(_UI, edges=(*shared, *ui_edges)),
        UnitTopology("basic.target", edges=(UnitEdge("requires", "sysinit.target"),)),
        UnitTopology("sysinit.target"),
        *extra,
    )


def test_shared_typed_prerequisites_with_core_do_not_block_replacement() -> None:
    assert _parse(*_default_dependencies()) == (_ALLOWED,)


def test_untyped_shared_prerequisites_still_fail_closed() -> None:
    _refused(
        UnitTopology("message_bus.service", dependencies=("basic.target",)),
        UnitTopology(_UI, dependencies=("basic.target",)),
        UnitTopology("basic.target"),
    )


@pytest.mark.parametrize("kind", ["requires", "requisite", "wants", "binds_to", "after"])
def test_nonpropagating_prerequisite_need_not_match_replacement_grammar(kind: str) -> None:
    mount = UnitTopology("data.mount")
    assert _parse(*_default_dependencies(mount, ui_edges=(UnitEdge(kind, "data.mount"),))) == (
        _ALLOWED,
    )


@pytest.mark.parametrize(
    "kind", ["conflicts", "propagates_stop_to", "on_success", "on_failure", "triggers"]
)
def test_stop_or_restore_effects_on_core_are_refused(kind: str) -> None:
    _refused(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI, edges=(UnitEdge(kind, "message_bus.service"),)),
    )


@pytest.mark.parametrize("kind", ["requires", "requisite", "binds_to", "part_of", "conflicts"])
def test_reverse_dependents_that_reach_core_are_refused(kind: str) -> None:
    # Stopping the UI stops the helper, whose stop propagates to the core bus.
    _refused(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI),
        UnitTopology(
            "ui_helper.service",
            edges=(UnitEdge(kind, _UI), UnitEdge("propagates_stop_to", "message_bus.service")),
        ),
    )


def test_untyped_reverse_dependent_is_treated_as_stop_propagating() -> None:
    _refused(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI),
        UnitTopology("ui_helper.service", dependencies=(_UI, "message_bus.service")),
    )


@pytest.mark.parametrize("kind", ["wants", "after", "before", "upholds"])
def test_nonpropagating_reverse_dependents_are_not_stopped(kind: str) -> None:
    assert _parse(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI),
        UnitTopology("ui_helper.service", edges=(UnitEdge(kind, _UI),)),
    ) == (_ALLOWED,)


@pytest.mark.parametrize(
    "kind", ["requires", "wants", "after", "before", "conflicts", "part_of", "upholds"]
)
def test_every_typed_edge_from_core_protects_its_target(kind: str) -> None:
    _refused(
        UnitTopology("message_bus.service", edges=(UnitEdge(kind, _UI),)),
        UnitTopology(_UI),
    )


@pytest.mark.parametrize(
    "edge",
    [
        UnitEdge("required_by", "basic.target"),
        UnitEdge("Requires", "basic.target"),
        UnitEdge("requires", "missing.target"),
        UnitEdge("requires", _UI),
        # An unhashable unit must be refused as metadata, not raise TypeError.
        UnitEdge("requires", cast(str, ["basic.target"])),
    ],
)
def test_unknown_kinds_targets_and_self_edges_fail_closed(edge: UnitEdge) -> None:
    _refused(*_default_dependencies(ui_edges=(edge,)))


def test_typed_cycles_fail_closed() -> None:
    _refused(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI, edges=(UnitEdge("wants", "loop.target"),)),
        UnitTopology("loop.target", edges=(UnitEdge("after", _UI),)),
    )


@pytest.mark.parametrize(
    "path",
    [
        f"/etc/systemd/system/{_UI}",
        f"/run/systemd/system/{_UI}",
        f"/lib/systemd/system/{_UI}",
        f"/etc/systemd/system/{_UI}.d",
        f"/etc/systemd/system/{_UI}.d/reviewed.conf",
        f"/etc/systemd/system/multi-user.target.wants/{_UI}",
        f"/etc/systemd/system/graphical.target.requires/{_UI}",
    ],
)
def test_replacement_may_own_only_its_unit_namespace(path: str) -> None:
    assert _parse(UnitTopology("message_bus.service"), UnitTopology(_UI, paths=(path,))) == (
        _ALLOWED,
    )


@pytest.mark.parametrize(
    "path",
    [
        "/etc/systemd/system.conf",
        "/etc/systemd/system.conf.d/watchdog.conf",
        "/etc/systemd/system-generators/ui",
        "/usr/lib/systemd/system-generators/ui",
        "/lib/systemd/system-generators/ui",
        "/etc/systemd/system-preset/90-ui.preset",
        "/etc/systemd/system-environment-generators/ui",
        "/etc/systemd/journald.conf",
        f"/var/run/systemd/system/{_UI}",
        f"/run/systemd/transient/{_UI}",
        f"/run/systemd/generator/{_UI}",
        f"/run/systemd/generator.late/{_UI}",
        "/etc/systemd/system/switch_ui_app@.service",
        "/etc/systemd/system/other.service",
        f"/etc/systemd/system/{_UI}.d/nested/reviewed.conf",
        f"/etc/systemd/system/{_UI}.d/reviewed.txt",
        f"/etc/systemd/system/multi-user.target.wants/{_UI}/child",
        f"/etc/systemd/system/multi-user.wants/{_UI}",
        "/etc/switch-ui.conf",
        "/home/root/ui",
    ],
)
def test_paths_outside_the_replacement_unit_namespace_are_refused(path: str) -> None:
    _refused(UnitTopology("message_bus.service"), UnitTopology(_UI, paths=(path,)))


def test_affected_reverse_dependent_paths_are_also_scoped() -> None:
    _refused(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI),
        UnitTopology(
            "ui_helper.service",
            edges=(UnitEdge("binds_to", _UI),),
            paths=("/etc/systemd/system.conf.d/helper.conf",),
        ),
    )


def test_alias_namespace_is_owned_by_the_replacement() -> None:
    alias = "stock-ui.service"
    assert _parse(
        UnitTopology("message_bus.service"),
        UnitTopology(_UI, aliases=(alias,), paths=(f"/etc/systemd/system/{alias}.d/x.conf",)),
    ) == (_ALLOWED,)
