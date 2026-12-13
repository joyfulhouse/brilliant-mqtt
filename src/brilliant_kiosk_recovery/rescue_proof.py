"""Rescue-owned commitment and readback. No device, service or installer access."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import UUID

from .helper import UNIT, Identity, KioskError, Record, StockImage, durable_write, require

OFFICE_STOCK = {
    "stock_unit": UNIT,
    "UnitFileState": "enabled",
    "ActiveState": "active",
    "SubState": "running",
    "Type": "notify",
    "Restart": "always",
    "RestartUSec": 3000000,
    "TimeoutStartUSec": 60000000,
    "TimeoutStopUSec": 60000000,
    "WatchdogUSec": 60000000,
    "KillMode": "control-group",
    "NRestarts": 0,
}


@dataclass(frozen=True)
class StockObservation:
    """A fresh read by the rescue provider, not the worker's success report."""

    identity: Identity
    stock: StockImage
    service: dict[str, object]
    offline_wired: bool
    ui_ready: bool
    sampled_at: float

    def verify(self, identity: Identity, expected: StockImage, started: float, now: float) -> None:
        require(type(self.sampled_at) is float and started <= self.sampled_at <= now)
        require(now - started <= 2)
        require(self.identity == identity and self.stock == expected)
        self.stock.check()
        require(self.service.keys() == OFFICE_STOCK.keys())
        for key, value in OFFICE_STOCK.items():
            actual = self.service[key]
            require(type(actual) is type(value) and actual == value)
        require(self.offline_wired is True and self.ui_ready is True)


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def binding(record: Record) -> str:
    if record.baseline is None:
        raise KioskError("missing_rescue_baseline")
    record.baseline.check()
    require(type(record.generation) is int and 0 < record.generation < 2**63)
    require(all(type(value) is str and value for value in asdict(record.identity).values()))
    for value in (record.identity.boot_id, record.transaction_id):
        require(str(UUID(value)) == value and UUID(value).int > 0)
    return _digest(
        [asdict(record.identity), record.transaction_id, record.generation, asdict(record.baseline)]
    )


@dataclass(frozen=True)
class Receipt:
    """Keep the accepted identity and state commitments, not a second copy of private files."""

    intent: str
    generation: int
    origin: Identity
    state: str
    persistent: str

    @classmethod
    def from_record(cls, record: Record) -> Receipt:
        intent = binding(record)
        assert record.baseline is not None
        return cls(
            intent,
            record.generation,
            record.identity,
            _digest(asdict(record.baseline.state())),
            _digest(record.baseline.persistent),
        )

    def check_stock(self, live: Identity, stock: StockImage) -> None:
        stock.check()
        require(
            live.panel_id == self.origin.panel_id
            and live.firmware_profile == self.origin.firmware_profile
        )
        require(str(UUID(live.boot_id)) == live.boot_id and UUID(live.boot_id).int > 0)
        if live.boot_id == self.origin.boot_id:
            require(_digest(asdict(stock.state())) == self.state)
        else:
            require(_digest(stock.persistent) == self.persistent)

    def check_interrupted(self, record: Record) -> None:
        if record.phase == "restoring":
            require(record.identity == self.origin and record.generation > self.generation)
            require(Receipt.from_record(record).state == self.state)
            require(record.removal_pending in {"", "remove", "purge"})
            require(not record.removal_pending or record.cleanup_pending is True)
        else:
            require(record.phase in {"handoff", "starting", "probation", "routing", "active"})
            require(record.cleanup_pending is False and record.removal_pending == "")
            require(record.retired_origin is None)
            require(self == Receipt.from_record(record))

    def write(self, path: Path) -> None:
        data = json.dumps(asdict(self), sort_keys=True).encode()
        durable_write(path, hashlib.sha256(data).hexdigest().encode() + b"\n" + data)
        require(self.read(path) == self)

    def retire(self, path: Path) -> None:
        require(self.read(path) == self)
        path.unlink()
        directory = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    @classmethod
    def read(cls, path: Path) -> Receipt | None:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size <= 4096)
            require(stat.S_IMODE(info.st_mode) == 0o600 and info.st_uid == os.geteuid())
            digest, data = stream.read(4097).split(b"\n", 1)
        require(hashlib.sha256(data).hexdigest().encode() == digest)
        fields = json.loads(data)
        fields["origin"] = Identity(**fields["origin"])
        return cls(**fields)
