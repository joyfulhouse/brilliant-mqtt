"""Exercise the detached kiosk worker without a panel, network or systemd."""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from brilliant_kiosk_recovery import helper as kiosk_helper
from brilliant_kiosk_recovery import service as kiosk_service
from brilliant_kiosk_recovery.helper import (
    UNIT,
    Cleanup,
    Evidence,
    Health,
    Identity,
    KioskError,
    KioskHelper,
    Release,
    StockImage,
)
from brilliant_kiosk_recovery.service import KioskService

BOOT = str(uuid4())
IDENTITY = Identity("pilot", "reviewed", BOOT)
BASELINE = StockImage(UNIT, "files+modes", "runtime links", "display", True, True, 31, 32)
INVENTORY = {"ui": (3, hashlib.sha256(b"app").hexdigest())}
FIRST = Release("a" * 64, "b" * 64, "1.0.0", INVENTORY)
SECOND = Release("c" * 64, "d" * 64, "1.1.0", INVENTORY)
RELEASES = {("pilot", "reviewed", item.manifest_sha256): item for item in (FIRST, SECOND)}


class Clock:
    now = 100.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class Panel:
    live = IDENTITY
    stock = BASELINE
    manager = True
    rescue = True
    proof = Evidence(True, True, True, True, True, True, True, True, True, True, True)
    running = False
    broker = True
    wired = True
    progressing = True
    frames = 0
    generation = 0
    clean = True
    cleanup_ok = True
    corrupt_restore = False
    crash = False
    tamper = False
    routes = "stock"

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.events: list[str] = []

    def identity(self) -> Identity:
        return self.live

    def exclusive_manager(self) -> bool:
        return self.manager

    def evidence(self) -> Evidence:
        return replace(self.proof, broker_online=self.broker and self.proof.broker_online)

    def snapshot(self) -> StockImage:
        return self.stock

    def prove_restore(self, stock: StockImage) -> bool:
        self.events.append("prove_restore")
        return self.rescue and stock.state() == BASELINE.state()

    def prove_stock_transition(self, origin: Identity, live: Identity, stock: StockImage) -> bool:
        self.events.append("prove_transition")
        return (
            origin == IDENTITY and live.firmware_profile == "verified_stock" and stock == NEW_STOCK
        )

    def stage(self, release: Release, tree: Path) -> Path:
        sealed = tree.parent / release.manifest_sha256
        shutil.copytree(tree, sealed, dirs_exist_ok=True)
        if self.tamper:
            (sealed / "ui").write_bytes(b"bad")
        return sealed

    def self_test(self, release: Release) -> bool:
        self.events.append("self_test")
        return True

    def fence(self, generation: int) -> None:
        self.events.append("fence")
        self.routes = "none"
        self.generation = generation

    def drain(self) -> None:
        self.events.append("drain")
        self.running = False

    def drained(self) -> bool:
        return not self.running

    def stop_stock(self, stock: StockImage) -> None:
        assert not self.running and self.routes == "none"
        self.events.append("stop_stock")
        # Core PIDs are live process identity; a stock adapter can never restore them.
        self.stock = replace(
            stock,
            active=False,
            enabled=False,
            bus_pid=self.stock.bus_pid,
            bridge_pid=self.stock.bridge_pid,
        )
        if self.crash:
            raise SystemExit

    def display_free(self) -> bool:
        return not self.stock.active and not self.running

    def start(self, release: Release, generation: int) -> None:
        assert self.display_free() and generation == self.generation
        self.events.append("start")
        self.running = True

    def health(self) -> Health:
        self.frames += int(self.progressing)
        return Health(
            self.generation,
            self.frames,
            self.clock.monotonic(),
            self.wired,
            self.broker,
            True,
            self.running,
            True,
            False,
        )

    def core_ok(self, stock: StockImage, *, offline: bool) -> bool:
        live = (self.stock.bus_pid, self.stock.bridge_pid)
        return live == (stock.bus_pid, stock.bridge_pid) and (offline or self.broker)

    def route_kiosk(self, generation: int) -> None:
        assert self.running and generation == self.generation
        self.events.append("route_kiosk")
        self.routes = "kiosk"

    def restore(self, stock: StockImage) -> None:
        assert not self.running and self.routes == "none"
        self.events.append("restore")
        restored = replace(stock, bus_pid=self.stock.bus_pid, bridge_pid=self.stock.bridge_pid)
        self.stock = replace(restored, runtime="wrong") if self.corrupt_restore else restored

    def restore_persistent(self, persistent: str) -> None:
        self.events.append("restore_persistent")
        self.stock = replace(BASELINE, runtime="new boot", persistent=persistent)

    def stock_ready(self) -> bool:
        return self.stock.active and not self.running

    def route_stock(self, routes: str, generation: int) -> bool:
        assert self.stock_ready() and routes == BASELINE.routes and generation == self.generation
        self.events.append("route_stock")
        self.routes = "stock"
        return self.clean

    def cleanup(self, *, purge: bool) -> Cleanup:
        assert self.routes == "stock" and self.stock_ready()
        self.events.append("purge" if purge else "remove")
        return Cleanup(True, self.cleanup_ok, self.clean, True, purge)


class Rig:
    def __init__(self, root: Path, clock: Clock) -> None:
        self.root = root
        self.panel = Panel(clock)
        self.helper = KioskHelper(root, self.panel, RELEASES.copy())
        self.tree = root / "tree"
        self.tree.mkdir()
        (self.tree / "ui").write_bytes(b"app")

    def request(self, action: str, release: Release | None) -> dict[str, object]:
        probe = self.helper.probe()
        return {
            "plugin_id": "ha_kiosk",
            "panel_id": probe["panel_id"],
            "boot_id": probe["boot_id"],
            "firmware_profile": probe["firmware_profile"],
            "generation": probe["generation"],
            "previous_manifest_sha256": probe["manifest_sha256"],
            "transaction_id": str(uuid4()),
            "action": action,
            "manifest_sha256": release.manifest_sha256 if release else "",
            "artifact_sha256": release.artifact_sha256 if release else "",
            "version": release.version if release else "",
        }

    def run(self, action: str, release: Release | None = None) -> dict[str, object]:
        return self.helper.apply(self.request(action, release), self.tree if release else None)


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Rig:
    clock = Clock()
    monkeypatch.setattr(kiosk_helper, "time", clock)
    return Rig(tmp_path, clock)


def test_offline_ha_update_rollback_disable_enable_and_purge(rig: Rig) -> None:
    assert rig.run("install", FIRST)["owner"] == "brilliant-mqtt"
    assert rig.panel.events == [
        "self_test",
        "prove_restore",
        "fence",
        "drain",
        "stop_stock",
        "start",
        "route_kiosk",
    ]
    assert rig.panel.frames == 61
    assert rig.run("update", SECOND)["generation"] == 2
    assert rig.helper.read().baseline == BASELINE
    assert rig.run("rollback", FIRST)["manifest_sha256"] == FIRST.manifest_sha256
    assert rig.run("disable")["owner"] == "stock"
    assert rig.panel.stock == BASELINE and rig.helper.read().current == FIRST.manifest_sha256
    assert rig.run("enable", FIRST)["generation"] == 5
    assert rig.run("purge")["cleanup_complete"] is True
    assert rig.panel.events[-3:] == ["restore", "route_stock", "purge"]
    assert rig.helper.read().baseline is None


@pytest.mark.parametrize("attribute", ["manager", "rescue", "broker"])
def test_takeover_requires_local_proof(rig: Rig, attribute: str) -> None:
    setattr(rig.panel, attribute, False)
    with pytest.raises(KioskError):
        rig.run("install", FIRST)
    assert "fence" not in rig.panel.events and rig.panel.stock == BASELINE


@pytest.mark.parametrize("item", Evidence.__dataclass_fields__)
def test_every_profile_gate_is_mandatory(rig: Rig, item: str) -> None:
    rig.panel.proof = replace(rig.panel.proof, **{item: False})
    assert rig.helper.probe()["eligible"] is False
    with pytest.raises(KioskError):
        rig.run("install", FIRST)
    assert not rig.panel.events


def test_timeout_after_stock_stop_requires_verified_handback(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    def timeout(release: Release, generation: int) -> None:
        raise TimeoutError

    monkeypatch.setattr(rig.panel, "start", timeout)
    assert rig.run("install", FIRST)["recovered"] is True
    assert rig.panel.stock == BASELINE and rig.panel.routes == "stock"


def test_unverified_secret_cleanup_blocks_reenable_even_after_recover(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.cleanup_ok = False
    assert not rig.run("purge")["cleanup_complete"]
    assert not rig.run("recover")["cleanup_complete"]
    assert not rig.helper.probe()["eligible"]
    rig.panel.cleanup_ok = True
    assert rig.run("remove")["cleanup_complete"]
    assert rig.panel.events[-1] == "purge"


@pytest.mark.parametrize("change", ["inactive", "masked", "other_unit", "no_runtime"])
def test_unrestorable_stock_never_stopped(rig: Rig, change: str) -> None:
    rig.panel.stock = {
        "inactive": replace(BASELINE, active=False),
        "masked": replace(BASELINE, enabled=False),
        "other_unit": replace(BASELINE, unit="message_bus.service"),
        "no_runtime": replace(BASELINE, runtime=""),
    }[change]
    with pytest.raises(KioskError):
        rig.run("install", FIRST)
    assert "stop_stock" not in rig.panel.events


@pytest.mark.parametrize(
    "key",
    [
        "panel_id",
        "boot_id",
        "firmware_profile",
        "plugin_id",
        "artifact_sha256",
        "version",
        "previous_manifest_sha256",
        "generation",
    ],
)
def test_stale_or_foreign_request(rig: Rig, key: str) -> None:
    request = rig.request("install", FIRST)
    request[key] = False if key == "generation" else "other"
    with pytest.raises(KioskError):
        rig.helper.apply(request, rig.tree)
    assert not rig.panel.events


@pytest.mark.parametrize("change", ["link", "extra", "bytes", "sealed"])
def test_independent_inventory_checks(rig: Rig, change: str) -> None:
    if change == "link":
        (rig.tree / "alias").symlink_to("ui")
    elif change == "extra":
        (rig.tree / "extra").touch()
    elif change == "bytes":
        (rig.tree / "ui").write_bytes(b"bad")
    else:
        rig.panel.tamper = True
    with pytest.raises(KioskError):
        rig.run("install", FIRST)
    assert not rig.panel.events


@pytest.mark.parametrize("attribute", ["wired", "progressing"])
def test_failed_probation_handback(rig: Rig, attribute: str) -> None:
    setattr(rig.panel, attribute, False)
    result = rig.run("install", FIRST)
    assert result["recovered"] is True and result["owner"] == "stock"
    assert rig.panel.events[-4:] == ["fence", "drain", "restore", "route_stock"]
    assert "route_kiosk" not in rig.panel.events


def test_loss_of_broker_once_only(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.broker = False
    rig.helper.monitor()
    assert rig.panel.stock == BASELINE and not rig.panel.running
    rig.panel.broker = True
    rig.helper.monitor()
    assert rig.panel.events.count("start") == 1
    assert rig.helper.probe()["generation"] == 2


def test_revocation_stops_active_release_even_if_another_remains(rig: Rig) -> None:
    rig.run("install", FIRST)
    del rig.helper.releases[("pilot", "reviewed", FIRST.manifest_sha256)]
    rig.helper.monitor()
    assert rig.panel.stock == BASELINE and rig.panel.routes == "stock"
    with pytest.raises(KioskError, match="unreviewed"):
        rig.run("enable", FIRST)


def test_damaged_journal_cannot_be_used_as_a_new_baseline(rig: Rig) -> None:
    rig.run("install", FIRST)
    path = rig.helper.path
    path.write_bytes(path.read_bytes().replace(b"files+modes", b"other files"))
    with pytest.raises(KioskError):
        rig.helper.read()
    assert rig.panel.events.count("stop_stock") == 1


def test_local_profile_required_for_rollout(rig: Rig) -> None:
    rig.helper.releases.clear()
    assert not rig.helper.probe()["eligible"]
    with pytest.raises(KioskError):
        rig.run("install", FIRST)
    assert not rig.panel.events


def test_restore_mismatch_blocks_cleanup_and_automatic_retries(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.corrupt_restore = True
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("remove")
    rig.helper.monitor()
    assert rig.panel.events.count("restore") == 1 and "remove" not in rig.panel.events
    assert rig.helper.read().baseline == BASELINE and not rig.helper.probe()["eligible"]
    rig.panel.corrupt_restore = False
    assert rig.run("recover")["owner"] == "stock"


def test_retained_cleanup_debt_survives_restart(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.clean = False
    assert not rig.run("remove")["cleanup_complete"]
    rig.helper = KioskHelper(rig.root, rig.panel, RELEASES)
    assert not rig.helper.probe()["eligible"]
    rig.panel.clean = True
    assert rig.run("remove")["cleanup_complete"]


def test_new_boot_uses_persistent_only_unknown_firmware_stays_fenced(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.live = replace(IDENTITY, boot_id=str(uuid4()))
    rig.helper.monitor()
    assert rig.panel.stock.runtime == "new boot" and "restore" not in rig.panel.events
    rig.panel.live = replace(rig.panel.live, firmware_profile="unknown")
    with pytest.raises(KioskError):
        rig.helper.monitor()
    assert rig.helper.read().phase == "recovery_required" and not rig.panel.running


NEW_STOCK = replace(BASELINE, persistent="new vendor", runtime="new links", bus_pid=62)
TRANSITIONS = frozenset({("pilot", "reviewed", "verified_stock")})


@pytest.mark.parametrize("disabled", [True, False])
def test_verified_post_ota_stock_allows_removal_without_replaying_old_files(
    rig: Rig, disabled: bool
) -> None:
    rig.run("install", FIRST)
    if disabled:
        rig.run("disable")
    rig.panel.events.clear()
    rig.panel.live = replace(IDENTITY, firmware_profile="unknown", boot_id=str(uuid4()))
    rig.panel.stock = NEW_STOCK
    with pytest.raises(KioskError, match="recovery_required"):
        rig.helper.monitor()
    assert rig.helper.probe()["owner"] == "repair_required"
    rig.panel.live = replace(rig.panel.live, firmware_profile="verified_stock")
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("recover")
    rig.helper = KioskHelper(rig.root, rig.panel, RELEASES, stock_transitions=TRANSITIONS)
    assert rig.run("recover")["owner"] == "stock"
    assert rig.helper.read().baseline == BASELINE
    rig.helper = KioskHelper(rig.root, rig.panel, RELEASES, stock_transitions=TRANSITIONS)
    assert not rig.helper.probe()["eligible"]
    with pytest.raises(KioskError):
        rig.run("enable", FIRST)
    assert rig.run("remove")["cleanup_complete"]
    assert rig.panel.stock == NEW_STOCK and rig.helper.read().baseline is None
    assert not {"restore", "restore_persistent", "start"}.intersection(rig.panel.events)
    assert rig.panel.events.count("prove_transition") >= 2


@pytest.mark.parametrize("problem", ["unverified", "inactive", "identity", "core"])
def test_post_ota_uncertainty_preserves_repair_and_never_cleans(
    rig: Rig, problem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.run("install", FIRST)
    rig.run("disable")
    rig.helper = KioskHelper(rig.root, rig.panel, RELEASES, stock_transitions=TRANSITIONS)
    rig.panel.events.clear()
    rig.panel.live = replace(IDENTITY, firmware_profile="verified_stock", boot_id=str(uuid4()))
    rig.panel.stock = NEW_STOCK
    if problem == "unverified":
        rig.panel.stock = BASELINE
    elif problem == "inactive":
        rig.panel.stock = replace(NEW_STOCK, active=False)
    else:

        def drift() -> bool:
            if problem == "identity":
                rig.panel.live = replace(rig.panel.live, boot_id=str(uuid4()))
            else:
                _restart_core(rig, bridge_pid=777)
            return True

        monkeypatch.setattr(rig.panel, "stock_ready", drift)
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("remove")
    assert rig.helper.read().baseline == BASELINE
    assert rig.helper.probe()["owner"] == "repair_required"
    assert not {"restore", "restore_persistent", "remove"}.intersection(rig.panel.events)


def test_restarted_supervisor_cannot_renew_an_old_lease(rig: Rig) -> None:
    rig.run("install", FIRST)
    service = KioskService(rig.root, KioskHelper(rig.root, rig.panel, RELEASES))
    service.tick(startup=True)
    service.tick()
    assert rig.panel.stock == BASELINE and not rig.panel.running
    assert service.helper.probe()["generation"] == 2
    assert rig.panel.events.count("restore") == 1


def test_monitor_gap_cannot_be_hidden_by_one_fresh_sample(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.clock.sleep(6)
    rig.helper.monitor()
    assert not rig.panel.running and rig.panel.stock == BASELINE


def test_worker_rearms_after_activation_alarm(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    service = KioskService(rig.root, rig.helper)
    request = rig.request("install", FIRST)
    transaction = str(request["transaction_id"])
    timers: list[float] = []

    class Loop:
        @staticmethod
        def sleep(seconds: float) -> None:
            if (service.jobs / transaction).exists():
                raise SystemExit
            service.command("prepare", transaction)
            job = service.jobs / transaction
            shutil.copytree(rig.tree, job / "tree")
            (job / "request").write_text(json.dumps(request))
            service.command("submit", transaction)

    def stage_test(release: Release) -> bool:
        rig.panel.clock.sleep(29)
        return True

    original_start = rig.panel.start

    def late_start(release: Release, generation: int) -> None:
        original_start(release, generation)
        rig.panel.clock.sleep(88)

    def alarm(generation: int) -> None:
        raise TimeoutError("kiosk_worker_deadline")

    monkeypatch.setattr(kiosk_service, "_arm", timers.append)
    monkeypatch.setattr(kiosk_service, "time", Loop())
    monkeypatch.setattr(rig.panel, "self_test", stage_test)
    monkeypatch.setattr(rig.panel, "start", late_start)
    monkeypatch.setattr(rig.panel, "route_kiosk", alarm)
    with pytest.raises(SystemExit):
        service.serve()
    assert service.command("result", transaction)["recovered"] is True
    assert timers == [4, 0, 4, 30, 90, 92, 180, 4, 0, 0]
    assert rig.helper.arm_timer is None and rig.panel.stock == BASELINE


def test_expired_stage_cannot_enter_handoff(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    def slow_test(release: Release) -> bool:
        rig.panel.clock.sleep(31)
        return True

    monkeypatch.setattr(rig.panel, "self_test", slow_test)
    with pytest.raises(TimeoutError):
        rig.run("install", FIRST)
    assert "fence" not in rig.panel.events and not rig.helper.path.exists()


def test_slow_route_cannot_commit_late_activation(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    def slow_route(generation: int) -> None:
        rig.panel.clock.sleep(121)

    monkeypatch.setattr(rig.panel, "route_kiosk", slow_route)
    result = rig.run("install", FIRST)
    assert result["recovered"] is True and rig.panel.stock == BASELINE


def test_expired_restore_blocks_cleanup_and_preserves_evidence(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.run("install", FIRST)
    restore = rig.panel.restore

    def slow_restore(stock: StockImage) -> None:
        restore(stock)
        rig.panel.clock.sleep(181)

    monkeypatch.setattr(rig.panel, "restore", slow_restore)
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("remove")
    assert rig.helper.read().baseline == BASELINE and "remove" not in rig.panel.events
    assert rig.helper.probe()["owner"] == "repair_required"


@pytest.mark.parametrize("crash", [False, True])
def test_detached_mailbox_and_interrupted_handoff(rig: Rig, crash: bool) -> None:
    service = KioskService(rig.root, rig.helper)
    request = rig.request("install", FIRST)
    transaction = str(request["transaction_id"])
    service.command("prepare", transaction)
    job = service.jobs / transaction
    shutil.copytree(rig.tree, job / "tree")
    (job / "request").write_text(json.dumps(request))
    service.command("submit", transaction)
    assert service.command("result", transaction) == {"pending": transaction}
    rig.panel.crash = crash
    if crash:
        with pytest.raises(SystemExit):
            service.tick()
        assert not rig.panel.stock.active
        service = KioskService(rig.root, KioskHelper(rig.root, rig.panel, RELEASES))
        service.tick(startup=True)
        assert rig.panel.stock == BASELINE and "start" not in rig.panel.events
        assert service.command("result", transaction) == {"failed": transaction}
    else:
        service.tick()
        assert service.command("result", transaction)["owner"] == "brilliant-mqtt"
    assert not (job / "tree").exists()


def _restart_core(rig: Rig, bus_pid: int | None = None, bridge_pid: int | None = None) -> None:
    stock = rig.panel.stock
    rig.panel.stock = replace(
        stock,
        bus_pid=stock.bus_pid if bus_pid is None else bus_pid,
        bridge_pid=stock.bridge_pid if bridge_pid is None else bridge_pid,
    )


@pytest.mark.parametrize(("bus", "bridge"), [(None, 77), (88, 99)])
def test_core_restart_while_active_still_hands_back_with_native_routes(
    rig: Rig, bus: int | None, bridge: int | None
) -> None:
    rig.run("install", FIRST)
    _restart_core(rig, bus, bridge)
    rig.helper.monitor()
    record = rig.helper.read()
    assert record.phase == "stock" and not record.cleanup_pending
    assert rig.panel.stock.state() == BASELINE.state() and rig.panel.routes == "stock"
    assert rig.run("enable", FIRST)["owner"] == "brilliant-mqtt"
    _restart_core(rig, bridge_pid=123)
    assert rig.run("disable")["owner"] == "stock" and rig.panel.routes == "stock"


def test_core_restart_after_disable_does_not_strand_enable(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.run("disable")
    _restart_core(rig, bridge_pid=55)
    assert rig.run("enable", FIRST)["owner"] == "brilliant-mqtt"


def test_core_restart_during_handback_is_not_reported_as_restored(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.run("install", FIRST)
    restore = rig.panel.restore

    def restart_during(stock: StockImage) -> None:
        restore(stock)
        _restart_core(rig, bridge_pid=500)

    monkeypatch.setattr(rig.panel, "restore", restart_during)
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("disable")
    assert rig.helper.read().phase == "recovery_required"


def test_lost_exclusive_manager_fences_once_and_records_repair(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.manager = False
    with pytest.raises(KioskError, match="recovery_required"):
        rig.helper.monitor()
    assert not rig.panel.running and rig.panel.routes == "none"
    assert "restore" not in rig.panel.events
    assert rig.helper.read().phase == "recovery_required"
    rig.helper.monitor()
    assert rig.panel.events.count("fence") == 2


@pytest.mark.parametrize("change", ["boot_id", "firmware_profile"])
def test_reinstall_after_purge_and_reboot_or_ota(rig: Rig, change: str) -> None:
    rig.run("install", FIRST)
    rig.run("purge")
    new = str(uuid4()) if change == "boot_id" else "reviewed_next"
    rig.panel.live = replace(IDENTITY, **{change: new})
    rig.helper.releases.update(
        {("pilot", rig.panel.live.firmware_profile, FIRST.manifest_sha256): FIRST}
    )
    rig.helper.monitor()
    assert rig.helper.read().identity == rig.panel.live
    assert rig.helper.probe()["eligible"] is True
    assert rig.run("install", FIRST)["owner"] == "brilliant-mqtt"


def test_purge_after_completed_remove_deletes_preferences(rig: Rig) -> None:
    rig.run("install", FIRST)
    assert rig.run("remove")["cleanup_complete"] is True
    rig.panel.cleanup_ok = False
    assert rig.run("purge")["cleanup_complete"] is False
    assert not rig.helper.probe()["eligible"]
    rig.panel.cleanup_ok = True
    assert rig.run("purge")["cleanup_complete"] is True
    assert rig.panel.events[-1] == "purge" and "restore" not in rig.panel.events[-2:]
    assert rig.helper.probe()["eligible"] is True


def test_nothing_to_disable_without_baseline(rig: Rig) -> None:
    with pytest.raises(KioskError):
        rig.run("disable")
    assert not rig.panel.events


def test_recover_ha_intent_before_first_panel_mutation(rig: Rig) -> None:
    abandoned = rig.request("install", FIRST)
    rig.panel.broker = False
    for generation in (1, 2):
        result = rig.run("recover")
        assert result["healthy"] is True and result["cleanup_complete"] is True
        assert result["owner"] == "stock" and result["manifest_sha256"] == ""
        assert result["generation"] == rig.helper.probe()["generation"] == generation
        assert rig.helper.read().baseline is None
    rig.panel.broker = True
    with pytest.raises(KioskError):
        rig.helper.apply(abandoned, rig.tree)
    assert rig.panel.events == ["prove_restore", "prove_restore"]
    assert rig.run("install", FIRST)["generation"] == 3


@pytest.mark.parametrize("problem", ["running", "inactive", "unproven", "core", "boot"])
def test_no_baseline_requires_independent_stock_evidence(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    if problem == "running":
        rig.panel.running = True
    elif problem == "inactive":
        rig.panel.stock = replace(BASELINE, active=False)
    elif problem == "unproven":
        rig.panel.rescue = False
    elif problem == "core":
        monkeypatch.setattr(rig.panel, "core_ok", lambda stock, offline: False)
    else:

        def changed_boot() -> bool:
            rig.panel.live = replace(IDENTITY, boot_id=str(uuid4()))
            return True

        monkeypatch.setattr(rig.panel, "stock_ready", changed_boot)
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("recover")
    assert rig.helper.probe()["owner"] == "repair_required"
    assert set(rig.panel.events) <= {"prove_restore"}


def test_no_baseline_recover_never_clears_cleanup_debt_or_lost_baseline(rig: Rig) -> None:
    rig.run("install", FIRST)
    active = rig.helper.read()
    rig.helper.save(replace(active, baseline=None))
    with pytest.raises(KioskError):
        rig.run("recover")
    rig.helper.save(active)
    rig.run("remove")
    rig.panel.cleanup_ok = False
    assert not rig.run("purge")["cleanup_complete"]
    debt = rig.helper.read()
    rig.helper.save(replace(debt, phase="cleanup"))
    rig.helper = KioskHelper(rig.root, rig.panel, RELEASES)
    assert rig.helper.probe()["owner"] == "repair_required"
    result = rig.run("recover")
    assert result["owner"] == "stock" and not result["cleanup_complete"]
    assert rig.helper.read().removal_pending == "purge" and not rig.helper.probe()["eligible"]
    rig.panel.cleanup_ok = True
    assert rig.run("remove")["cleanup_complete"]
    assert rig.panel.events[-1] == "purge"


def test_probe_never_reports_unverified_handback_as_stock(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.panel.corrupt_restore = True
    with pytest.raises(KioskError):
        rig.run("disable")
    probe = rig.helper.probe()
    assert probe["owner"] == "repair_required" and probe["manifest_sha256"] == ""
    rig.panel.corrupt_restore = False
    assert rig.run("recover")["owner"] == "stock"
    assert rig.helper.probe()["owner"] == "stock"


def test_failed_or_interrupted_data_purge_stays_retryable(rig: Rig) -> None:
    rig.run("install", FIRST)
    rig.run("remove")
    rig.panel.stock = replace(BASELINE, active=False)
    with pytest.raises(KioskError, match="recovery_required"):
        rig.run("purge")
    assert rig.helper.probe()["owner"] == "repair_required"
    with pytest.raises(KioskError):
        rig.run("recover")
    rig.panel.stock = BASELINE
    assert rig.run("purge")["cleanup_complete"] is True
    assert rig.helper.probe()["owner"] == "stock"


def _submit(service: KioskService, rig: Rig, action: str, release: Release | None) -> str:
    request = rig.request(action, release)
    transaction = str(request["transaction_id"])
    service.command("prepare", transaction)
    job = service.jobs / transaction
    if release is not None:
        shutil.copytree(rig.tree, job / "tree")
    (job / "request").write_text(json.dumps(request))
    service.command("submit", transaction)
    return transaction


@pytest.mark.parametrize("outcome", ["timeout", "refused"])
def test_failed_update_staging_keeps_healthy_kiosk_lease(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    """Staging may use its whole lease budget; the worker's 1 s loop must not expire it."""
    service = KioskService(rig.root, rig.helper)
    rig.run("install", FIRST)
    service.tick()
    assert rig.helper.read().phase == "active"

    def slow_self_test(release: Release) -> bool:
        # The real interrupt fires at four seconds; delivery is never instantaneous.
        rig.panel.clock.sleep(4.05 if outcome == "timeout" else 3.95)
        return outcome != "refused"

    monkeypatch.setattr(rig.panel, "self_test", slow_self_test)
    transaction = _submit(service, rig, "update", SECOND)
    service.tick()
    assert service.command("result", transaction) == {"failed": transaction}
    rig.panel.clock.sleep(1.2)  # serve() loop sleep plus result write and job cleanup
    service.tick()
    record = rig.helper.read()
    assert record.phase == "active" and record.current == FIRST.manifest_sha256
    assert rig.panel.running and rig.panel.events.count("start") == 1


@pytest.mark.parametrize("missing", ["firmware_profile", "boot_id"])
def test_unreadable_identity_fences_without_retiring_the_baseline(rig: Rig, missing: str) -> None:
    rig.run("install", FIRST)
    rig.panel.live = replace(IDENTITY, **{missing: ""})
    with pytest.raises(KioskError, match="recovery_required"):
        rig.helper.monitor()
    assert not rig.panel.running and rig.helper.read().retired_origin is None
    rig.panel.live = IDENTITY
    assert rig.run("recover")["owner"] == "stock"
    assert rig.panel.stock == BASELINE and rig.panel.routes == "stock"
    assert rig.run("enable", FIRST)["owner"] == "brilliant-mqtt"
