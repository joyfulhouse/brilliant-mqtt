"""Diagnostic-only classification of a set-variables response (#142).

The fixtures mirror the PUBLIC thrift schema (Brilliant-Home-Technology-Public/
thrift_types b12fe27, message_bus.thrift): ``SetVariableResponse{1: i64
timestamp, 4: list<ModifiedVariable> modified_variables = []}``,
``ModifiedVariable{variable_name, optional Variable variable, optional i64
deletion_timestamp}`` and ``Variable{name, optional value, optional timestamp,
externally_settable}``. They are synthetic, not captures: what the panel
actually returns for a same-value write is unvalidated (docs/issue-142-mode-noop-evidence.md).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from types import SimpleNamespace

import pytest

from brilliant_mqtt import bus as bus_mod
from brilliant_mqtt.bus import ReceiptClass, RpcBusAdapter, classify_receipt
from brilliant_mqtt.commands import VarSet


@dataclass
class _Variable:
    name: str
    value: str | None = None
    timestamp: int | None = None
    externally_settable: bool = True


@dataclass
class _ModifiedVariable:
    variable_name: str
    variable: _Variable | None = None
    deletion_timestamp: int | None = None


@dataclass
class _SetVariableResponse:
    # Field order differs from the thrift ids only so fixtures read positionally.
    modified_variables: list[_ModifiedVariable] = field(default_factory=list)
    timestamp: int = 1_700_000_000_000


def _modified(name: str, value: str | None) -> _ModifiedVariable:
    return _ModifiedVariable(name, _Variable(name, value, 1_700_000_000_000))


_REQUEST = {"mode_id": "away"}


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_SetVariableResponse([_modified("mode_id", "away")]), ReceiptClass.CHANGED),
        (
            _SetVariableResponse([_modified("mode_id", "away"), _modified("other", "1")]),
            ReceiptClass.CHANGED,
        ),
        (_SetVariableResponse([]), ReceiptClass.SAME_VALUE),
        (_SetVariableResponse([_modified("mode_id", "home")]), ReceiptClass.ACCEPTED),
        (_SetVariableResponse([_modified("other", "1")]), ReceiptClass.ACCEPTED),
        (
            _SetVariableResponse([_ModifiedVariable("mode_id", None, 1_700_000_000_000)]),
            ReceiptClass.ACCEPTED,
        ),
        (None, ReceiptClass.UNKNOWN),
        ("ok", ReceiptClass.UNKNOWN),
        (SimpleNamespace(timestamp="soon", modified_variables=[]), ReceiptClass.UNKNOWN),
        (SimpleNamespace(timestamp=1, modified_variables=None), ReceiptClass.UNKNOWN),
        (SimpleNamespace(timestamp=1, modified_variables=[object()]), ReceiptClass.UNKNOWN),
        (SimpleNamespace(timestamp=True, modified_variables=[]), ReceiptClass.UNKNOWN),
    ],
)
def test_schema_shaped_responses_classify(response: object, expected: ReceiptClass) -> None:
    assert classify_receipt(response, _REQUEST) is expected


def test_multi_variable_request_needs_every_value_for_changed() -> None:
    request = {"on": "1", "intensity": "750"}
    partial = _SetVariableResponse([_modified("on", "1")])
    full = _SetVariableResponse([_modified("on", "1"), _modified("intensity", "750")])

    assert classify_receipt(partial, request) is ReceiptClass.ACCEPTED
    assert classify_receipt(full, request) is ReceiptClass.CHANGED


def test_a_raising_response_is_unknown_not_an_error() -> None:
    class _Hostile:
        @property
        def modified_variables(self) -> list[object]:
            raise RuntimeError("closed-source attribute exploded")

    assert classify_receipt(_Hostile(), _REQUEST) is ReceiptClass.UNKNOWN


def test_failed_is_only_for_a_write_that_raised() -> None:
    assert ReceiptClass.FAILED.value == "failed"
    assert {member.value for member in ReceiptClass} == {
        "accepted",
        "changed",
        "same_value",
        "failed",
        "unknown",
    }


class _Observer:
    def __init__(self, response: object = None, error: Exception | None = None) -> None:
        self._response = response
        self._error = error

    async def request_set_variables_in_peripheral(
        self, peripheral_id: str, values: dict[str, str], *, device_id: str
    ) -> object:
        if self._error is not None:
            raise self._error
        return self._response


async def _write(observer: _Observer) -> str:
    adapter = RpcBusAdapter()
    adapter._obs = observer
    adapter._own_device_id = "own-device"
    receipt = await adapter.set_variables("own-device", "scene", [VarSet("mode_id", "away")])
    assert isinstance(receipt, str)
    return receipt


async def test_class_is_logged_but_the_settled_receipt_is_unchanged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The class only reaches the log; settlement still sees the bounded repr."""
    caplog.set_level(logging.DEBUG, logger=bus_mod.logger.name)
    response = _SetVariableResponse([])

    receipt = await _write(_Observer(response))

    assert receipt == bus_mod._normalize_receipt(response)
    assert "same_value" not in receipt
    assert any("receipt_class=same_value" in message for message in caplog.messages)


async def test_a_raising_write_logs_failed(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=bus_mod.logger.name)

    with pytest.raises(RuntimeError):
        await _write(_Observer(error=RuntimeError("bus refused")))

    assert any("receipt_class=failed" in message for message in caplog.messages)
