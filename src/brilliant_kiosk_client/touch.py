"""Synthetic ARM32 input_event decoder. Only the selected touchscreen stream is accepted."""

from __future__ import annotations

import struct
from dataclasses import dataclass

from . import CANCEL, DOWN, HEIGHT, MOVE, UP, WIDTH, ClientError

EVENT = struct.Struct("<IIHHi")
EV_SYN, EV_KEY, EV_ABS = 0, 1, 3
SYN_REPORT, SYN_DROPPED = 0, 3
BTN_TOUCH = 330
ABS_X, ABS_Y = 0, 1
SLOT, MT_X, MT_Y, TRACKING = 47, 53, 54, 57
CORNER = 48
HOLD_SECONDS = 2.0
Point = tuple[int, int]
Action = tuple[int, int, int]


@dataclass
class Contact:
    tracking: int
    horizontal: int | None = None
    vertical: int | None = None


class Touch:
    """Route single contacts only. A reserved or ambiguous gesture stays local until lift."""

    def __init__(self, mode: str = "mt") -> None:
        if mode not in ("mt", "abs"):
            raise ClientError("unknown_input_mode")
        self.multi = mode == "mt"
        self.slot = 0
        self.contacts: dict[int, Contact] = {}
        # Linux drops unchanged ABS_MT values per slot, even for a new tracking
        # ID, so a reused slot starts from that slot's last reported position.
        self.positions: dict[int, tuple[int | None, int | None]] = {}
        self.single = Contact(0)
        self.reported: Point | None = None
        self.return_at: float | None = None
        self.blocked = False
        self.pending = bytearray()

    def feed(self, data: bytes, now: float, ready: bool) -> list[Action]:
        if len(data) > 4096:
            raise ClientError("input_overflow")
        self.pending.extend(data)
        actions: list[Action] = []
        complete = len(self.pending) // EVENT.size * EVENT.size
        for offset in range(0, complete, EVENT.size):
            _, _, event, code, value = EVENT.unpack_from(self.pending, offset)
            if event == EV_SYN and code == SYN_DROPPED:
                raise ClientError("input_lost")
            if event == EV_SYN and code == SYN_REPORT:
                action = self._report(now, ready)
                if action is not None:
                    actions.append(action)
            elif event == EV_ABS:
                self._axis(code, value)
            elif not self.multi and event == EV_KEY and code == BTN_TOUCH:
                if value == 1:
                    self.contacts[0] = self.single
                elif value == 0:
                    self.contacts.clear()
                    self.return_at = None
        del self.pending[:complete]
        return actions

    def _axis(self, code: int, value: int) -> None:
        if self.multi:
            if code == SLOT:
                if not 0 <= value < 16:
                    raise ClientError("invalid_slot")
                self.slot = value
            elif code == TRACKING:
                if value == -1:
                    self.contacts.pop(self.slot, None)
                    self.return_at = None
                elif value >= 0:
                    if self.contacts or self.reported is not None:
                        self.blocked = True
                        self.return_at = None
                    self.contacts[self.slot] = Contact(
                        value, *self.positions.get(self.slot, (None, None))
                    )
                else:
                    raise ClientError("invalid_tracking")
            contact = self.contacts.get(self.slot)
            axes = (MT_X, MT_Y)
        else:
            contact = self.single
            axes = (ABS_X, ABS_Y)
        if contact is None or code not in axes:
            return
        if code == axes[0] and 0 <= value < WIDTH:
            contact.horizontal = value
        elif code == axes[1] and 0 <= value < HEIGHT:
            contact.vertical = value
        else:
            raise ClientError("invalid_coordinate")
        if self.multi:
            self.positions[self.slot] = contact.horizontal, contact.vertical
        if value >= CORNER:
            self.return_at = None

    def _report(self, now: float, ready: bool) -> Action | None:
        previous = self.reported
        if not self.contacts:
            self.reported = self.return_at = None
            self.blocked = False
            return (UP, *previous) if previous is not None else None
        if len(self.contacts) != 1 or self.blocked:
            self.blocked = True
            self.reported = None
            return (CANCEL, 0, 0) if previous is not None else None
        contact = next(iter(self.contacts.values()))
        horizontal, vertical = contact.horizontal, contact.vertical
        if horizontal is None or vertical is None:
            return None
        if horizontal < CORNER and vertical < CORNER:
            self.blocked = True
            self.reported = None
            if previous is None:
                self.return_at = now + HOLD_SECONDS
                return None
            return (CANCEL, 0, 0)
        if not ready:
            self.blocked = True
            return None
        point = horizontal // 2, vertical // 2
        self.reported = point
        if previous == point:
            return None
        return (DOWN if previous is None else MOVE, *point)
