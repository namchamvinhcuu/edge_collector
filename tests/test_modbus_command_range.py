# -*- coding: utf-8 -*-
"""Regression tests for the per-dtype RANGE check on the Modbus write path
(`_range_error` + its call in `ModbusDriver.command`, task modbus-write-range).

Bug: before the check, a value outside the register's representable range was silently WRAPPED and
written to the real PLC/inverter and still reported ok:
  u16/i16: `round(raw) & 0xFFFF`      (70000 -> 4464, -1 into u16 -> 65535, 40000 into i16 -> -25536)
  u32/unknown dtype: `& 0xFFFFFFFF`   (2**32 -> 0, -1 -> 0xFFFFFFFF)
Now an out-of-range value is REJECTED (`{"ok": False, "status": "error", "error": ...}`) WITHOUT any
client call, and logged as a WARNING. In-range writes are byte-for-byte what they always were.

The integer range is checked on `round(raw)` (the value that would really be written), so max+0.4 is
accepted and max+0.6 rejected. Everything runs a REAL `ModbusDriver` with a fake pymodbus client
(same style as tests/test_modbus_command_rounding.py): no socket, no device.
"""
import logging
import math
import struct

import pytest

from edge_collector.command_exec import Command, execute_command
from edge_collector.drivers.modbus import ModbusDriver

from test_api_command_contract import CH, PLC, _Mgr, _client, _post
from test_api_command_contract import _ring  # noqa: F401  (autouse fixture: clears the request ring)

pytestmark = pytest.mark.anyio

MODBUS_LOGGER = "edge.modbus"
_ABSENT = object()
_F32_MAX = 3.4028234663852886e38


@pytest.fixture
def anyio_backend():
    return "asyncio"


class _OkResponse:
    def isError(self):
        return False


class _FakeAsyncModbusClient:
    """Records write_register()/write_registers(); never touches a network or a device."""

    def __init__(self):
        self.calls = []            # [(method, addr, value_or_values, device_id), ...]

    async def write_register(self, addr, value, device_id=None):
        self.calls.append(("write_register", addr, value, device_id))
        return _OkResponse()

    async def write_registers(self, addr, values, device_id=None):
        self.calls.append(("write_registers", addr, values, device_id))
        return _OkResponse()

    def close(self):
        pass


def _make_driver(dtype="u16", scale=1, offset=0.0, ch="speed", code="SRC1"):
    """Real ModbusDriver; `dtype=_ABSENT` leaves the "dtype" key out of the point entirely."""
    point = {"ch": ch, "reg": "HR40001", "scale": scale, "offset": offset, "write": True}
    if dtype is not _ABSENT:
        point["dtype"] = dtype
    cfg = {"code": code, "kind": "modbus_tcp", "unit_id": 1, "points": [point]}
    driver = ModbusDriver(cfg, channels=[], on_reading=lambda *a, **kw: None)
    driver._client = _FakeAsyncModbusClient()
    return driver


# (low, high) of each integer dtype, spelled out here independently of the production table.
RANGES = {"i16": (-32768, 32767), "u16": (0, 65535),
          "i32": (-2 ** 31, 2 ** 31 - 1), "u32": (0, 2 ** 32 - 1)}


def _old_call(dtype, raw):
    """The call the driver made BEFORE the range check, for an in-range `raw` (independent of
    `_encode_32`): this is what must still be written, unchanged."""
    n = round(raw)
    if dtype in ("i16", "u16"):
        return ("write_register", 0, n & 0xFFFF, 1)
    fmt = ">i" if dtype == "i32" else ">I"
    packed = struct.pack(fmt, n if dtype == "i32" else n & 0xFFFFFFFF)
    return ("write_registers", 0, list(struct.unpack(">HH", packed)), 1)


def _range_text(dtype):
    low, high = RANGES[dtype]
    return "%s..%s" % (low, high)


async def _assert_rejected(driver, value, dtype=None, *, range_text=None):
    result = await driver.command("speed", "write", value)
    assert result["ok"] is False and result["status"] == "error", result
    assert set(result) == {"ok", "status", "error"}, result
    assert isinstance(result["error"], str) and result["error"]
    if dtype is not None:
        assert _range_text(dtype) in result["error"], result
        assert dtype in result["error"], result
    if range_text is not None:
        assert range_text in result["error"], result
    assert driver._client.calls == []
    return result


async def _assert_accepted(driver, value, expected_call):
    result = await driver.command("speed", "write", value)
    assert result == {"ok": True, "status": "ok"}
    assert driver._client.calls == [expected_call]


# ---------------------------------------------------------------------------
# 1) every dtype x boundary (+ rounding edges)
# ---------------------------------------------------------------------------

def _boundary_cases():
    cases = []
    for dtype, (low, high) in RANGES.items():
        cases += [
            (dtype, low, True, "min"), (dtype, high, True, "max"),
            (dtype, low - 1, False, "min-1"), (dtype, high + 1, False, "max+1"),
            (dtype, high + 0.4, True, "max+0.4"), (dtype, high + 0.6, False, "max+0.6"),
            (dtype, low - 0.4, True, "min-0.4"), (dtype, low - 0.6, False, "min-0.6"),
            (dtype, low + 1, True, "min+1"), (dtype, high - 1, True, "max-1"),
        ]
    return cases


_BOUNDARY = _boundary_cases()


@pytest.mark.parametrize("dtype,value,ok,_label", _BOUNDARY,
                         ids=["%s-%s" % (d, lbl) for d, _v, _o, lbl in _BOUNDARY])
async def test_integer_dtype_boundaries(dtype, value, ok, _label):
    driver = _make_driver(dtype=dtype)

    if ok:
        await _assert_accepted(driver, value, _old_call(dtype, float(value)))
    else:
        await _assert_rejected(driver, value, dtype)


# Literal wire words for the extremes, so the expected values do not come from the same maths as the
# code under test.
@pytest.mark.parametrize("dtype,value,expected", [
    ("i16", -32768, ("write_register", 0, 0x8000, 1)),
    ("i16", 32767, ("write_register", 0, 0x7FFF, 1)),
    ("u16", 0, ("write_register", 0, 0x0000, 1)),
    ("u16", 65535, ("write_register", 0, 0xFFFF, 1)),
    ("i32", -2 ** 31, ("write_registers", 0, [0x8000, 0x0000], 1)),
    ("i32", 2 ** 31 - 1, ("write_registers", 0, [0x7FFF, 0xFFFF], 1)),
    ("u32", 0, ("write_registers", 0, [0x0000, 0x0000], 1)),
    ("u32", 2 ** 32 - 1, ("write_registers", 0, [0xFFFF, 0xFFFF], 1)),
], ids=["i16-min", "i16-max", "u16-min", "u16-max", "i32-min", "i32-max", "u32-min", "u32-max"])
async def test_extremes_write_the_literal_register_words(dtype, value, expected):
    driver = _make_driver(dtype=dtype)

    await _assert_accepted(driver, value, expected)


@pytest.mark.parametrize("dtype", list(RANGES))
async def test_rejection_logs_a_warning_and_acceptance_does_not(dtype, caplog):
    low, high = RANGES[dtype]
    caplog.set_level(logging.DEBUG, logger=MODBUS_LOGGER)
    driver = _make_driver(dtype=dtype)

    await driver.command("speed", "write", high)
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []

    caplog.clear()
    await driver.command("speed", "write", high + 1)
    warnings = [r for r in caplog.records if r.name == MODBUS_LOGGER and r.levelno == logging.WARNING]
    assert len(warnings) == 1
    text = warnings[0].getMessage()
    assert "SRC1.speed" in text and str(high + 1) in text


async def test_half_way_values_are_checked_on_the_value_actually_written():
    """round() is half-to-even: -32768.5 is written as -32768 (in range, accepted) while 32767.5 is
    written as 32768 (out of range, rejected) - the check must follow the written value."""
    ok_driver = _make_driver(dtype="i16")
    await _assert_accepted(ok_driver, -32768.5, ("write_register", 0, 0x8000, 1))

    bad_driver = _make_driver(dtype="i16")
    await _assert_rejected(bad_driver, 32767.5, "i16")


# ---------------------------------------------------------------------------
# 2) the reported bugs
# ---------------------------------------------------------------------------

async def test_u16_70000_is_rejected_not_written_as_4464():
    """Regression: 70000 & 0xFFFF == 4464 used to be written to the PLC."""
    assert 70000 & 0xFFFF == 4464
    driver = _make_driver(dtype="u16")

    await _assert_rejected(driver, 70000, "u16")


async def test_u16_negative_one_is_rejected_not_written_as_65535():
    assert -1 & 0xFFFF == 65535
    driver = _make_driver(dtype="u16")

    await _assert_rejected(driver, -1, "u16")


async def test_i16_40000_is_rejected_not_wrapped_negative():
    driver = _make_driver(dtype="i16")

    await _assert_rejected(driver, 40000, "i16")


async def test_i16_negative_one_is_still_written_as_twos_complement():
    driver = _make_driver(dtype="i16")

    await _assert_accepted(driver, -1, ("write_register", 0, 0xFFFF, 1))


@pytest.mark.parametrize("value", [2 ** 32, -1], ids=["2^32", "minus-1"])
async def test_u32_out_of_range_is_rejected_not_wrapped(value):
    driver = _make_driver(dtype="u32")

    await _assert_rejected(driver, value, "u32")


async def test_i32_2_pow_31_is_rejected():
    driver = _make_driver(dtype="i32")

    await _assert_rejected(driver, 2 ** 31, "i32")


async def test_i32_negative_one_is_still_written_as_twos_complement():
    driver = _make_driver(dtype="i32")

    await _assert_accepted(driver, -1, ("write_registers", 0, [0xFFFF, 0xFFFF], 1))


# ---------------------------------------------------------------------------
# 3) scale / offset: the range applies to the RAW register value
# ---------------------------------------------------------------------------

async def test_scale_tenth_u16_raw_65535_accepted_65536_rejected():
    assert 6553.5 / 0.1 == 65535.0 and 6553.6 / 0.1 == 65536.0     # premise (measured)
    accept = _make_driver(dtype="u16", scale=0.1)
    await _assert_accepted(accept, 6553.5, ("write_register", 0, 0xFFFF, 1))

    reject = _make_driver(dtype="u16", scale=0.1)
    await _assert_rejected(reject, 6553.6, "u16")


async def test_scale_makes_a_large_engineering_value_fit():
    """The same engineering value is fine or not depending on the scale: value 70000 with scale 10
    gives raw 7000 (fits u16), value 7000 with scale 0.1 gives raw 70000 (does not)."""
    big_scale = _make_driver(dtype="u16", scale=10)
    await _assert_accepted(big_scale, 70000, ("write_register", 0, 7000, 1))

    small_scale = _make_driver(dtype="u16", scale=0.1)
    await _assert_rejected(small_scale, 7000.0, "u16")


async def test_negative_offset_shifts_the_accepted_window_of_the_engineering_value():
    # raw = (value - (-100)) / 1 = value + 100
    accept = _make_driver(dtype="u16", offset=-100)
    await _assert_accepted(accept, 65435, ("write_register", 0, 0xFFFF, 1))

    reject = _make_driver(dtype="u16", offset=-100)
    await _assert_rejected(reject, 65436, "u16")

    low = _make_driver(dtype="u16", offset=-100)
    await _assert_accepted(low, -100, ("write_register", 0, 0, 1))

    below = _make_driver(dtype="u16", offset=-100)
    await _assert_rejected(below, -101, "u16")


async def test_positive_offset_can_push_a_small_value_below_zero():
    driver = _make_driver(dtype="u16", offset=10)

    await _assert_rejected(driver, 5, "u16")          # raw = -5


async def test_negative_scale_is_applied_before_the_range_check():
    accept = _make_driver(dtype="i16", scale=-1)
    await _assert_accepted(accept, -5, ("write_register", 0, 5, 1))         # raw = 5

    reject = _make_driver(dtype="i16", scale=-1)
    await _assert_rejected(reject, -40000, "i16")                           # raw = 40000


async def test_scale_and_offset_for_i32_range():
    # raw = (value - 1) / 0.5 = 2 * value - 2
    accept = _make_driver(dtype="i32", scale=0.5, offset=1)
    await _assert_accepted(accept, 1073741824.5, _old_call("i32", 2 ** 31 - 1 + 0.0))

    reject = _make_driver(dtype="i32", scale=0.5, offset=1)
    await _assert_rejected(reject, 1073741825.5, "i32")                     # raw = 2**31 + 1


# ---------------------------------------------------------------------------
# 4) f32, unknown dtype, case-insensitivity, default dtype
# ---------------------------------------------------------------------------

_NO_RAW_ERRORS = ("struct", "overflow", "too large", "pack", "bytes")


@pytest.mark.parametrize("value", [1e39, -1e39, 1e300, -1e300, _F32_MAX * 2,
                                   math.nextafter(_F32_MAX, math.inf),
                                   -math.nextafter(_F32_MAX, math.inf)],
                         ids=["1e39", "-1e39", "1e300", "-1e300", "2xmax", "next-above-max",
                              "neg-next-above-max"])
async def test_f32_beyond_float32_max_is_rejected_cleanly(value):
    driver = _make_driver(dtype="f32")

    result = await _assert_rejected(driver, value, range_text="f32")

    assert not any(w in result["error"].lower() for w in _NO_RAW_ERRORS), result


@pytest.mark.parametrize("value", [_F32_MAX, -_F32_MAX, 42.5, -42.5, 1e-45, 1e-50, 0.0, -0.0, 1e38],
                         ids=["max", "neg-max", "normal", "neg-normal", "tiny", "tinier-than-denormal",
                              "zero", "neg-zero", "1e38"])
async def test_f32_in_range_values_are_written_as_before(value):
    driver = _make_driver(dtype="f32")
    expected_words = list(struct.unpack(">HH", struct.pack(">f", value)))

    await _assert_accepted(driver, value, ("write_registers", 0, expected_words, 1))


async def test_f32_negative_zero_keeps_its_sign_bit():
    driver = _make_driver(dtype="f32")

    await _assert_accepted(driver, -0.0, ("write_registers", 0, [0x8000, 0x0000], 1))


async def test_f32_with_scale_range_applies_to_the_raw_value():
    # raw = 1e38 / 0.01 = 1e40 > float32 max -> rejected even though 1e38 itself is fine
    driver = _make_driver(dtype="f32", scale=0.01)

    await _assert_rejected(driver, 1e38, range_text="f32")


@pytest.mark.parametrize("dtype", ["u64", "i64", "bogus", "f64"])
async def test_unknown_dtype_uses_the_u32_range(dtype):
    low, high = RANGES["u32"]
    for value in (high + 1, -1):
        driver = _make_driver(dtype=dtype)
        await _assert_rejected(driver, value, range_text=_range_text("u32"))

    ok = _make_driver(dtype=dtype)
    await _assert_accepted(ok, high, ("write_registers", 0, [0xFFFF, 0xFFFF], 1))
    ok2 = _make_driver(dtype=dtype)
    await _assert_accepted(ok2, 70000, ("write_registers", 0, [0x0001, 0x1170], 1))
    ok3 = _make_driver(dtype=dtype)
    await _assert_accepted(ok3, 0, ("write_registers", 0, [0, 0], 1))


@pytest.mark.parametrize("dtype", ["U16", "I16", "U32", "I32", "F32"])
async def test_dtype_is_case_insensitive(dtype):
    lower = dtype.lower()
    if lower == "f32":
        await _assert_rejected(_make_driver(dtype=dtype), 1e39, range_text="f32")
        return
    low, high = RANGES[lower]
    await _assert_rejected(_make_driver(dtype=dtype), high + 1, lower)
    await _assert_rejected(_make_driver(dtype=dtype), low - 1, lower)
    await _assert_accepted(_make_driver(dtype=dtype), high, _old_call(lower, float(high)))


@pytest.mark.parametrize("dtype", [_ABSENT, None, ""], ids=["key-absent", "none", "empty-string"])
async def test_missing_dtype_defaults_to_u16(dtype):
    await _assert_rejected(_make_driver(dtype=dtype), 70000, "u16")
    await _assert_rejected(_make_driver(dtype=dtype), -1, "u16")
    await _assert_accepted(_make_driver(dtype=dtype), 65535, ("write_register", 0, 0xFFFF, 1))
    await _assert_accepted(_make_driver(dtype=dtype), 0, ("write_register", 0, 0, 1))


# ---------------------------------------------------------------------------
# 5) value forms and the older non-finite check (unchanged)
# ---------------------------------------------------------------------------

_NONFINITE_ERR = {"ok": False, "status": "error", "error": "value không phải số hữu hạn"}


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", float("nan"), float("inf")],
                         ids=["str-nan", "str-inf", "str-neg-inf", "nan", "inf"])
@pytest.mark.parametrize("dtype", ["u16", "i32", "f32"])
async def test_non_finite_value_is_still_rejected_by_the_older_check(dtype, value):
    driver = _make_driver(dtype=dtype)

    result = await driver.command("speed", "write", value)

    assert result == _NONFINITE_ERR
    assert driver._client.calls == []


async def test_numeric_string_value_still_works():
    driver = _make_driver(dtype="u16")

    await _assert_accepted(driver, "123", ("write_register", 0, 123, 1))


async def test_numeric_string_out_of_range_is_rejected():
    driver = _make_driver(dtype="u16")

    await _assert_rejected(driver, "70000", "u16")


@pytest.mark.parametrize("dtype", ["u16", "i16", "i32", "u32", "f32", "u64"])
async def test_huge_finite_number_is_rejected_without_crashing(dtype):
    driver = _make_driver(dtype=dtype)

    result = await driver.command("speed", "write", 1e300)

    assert result["ok"] is False and result["status"] == "error"
    assert result["error"] != _NONFINITE_ERR["error"]             # finite: the RANGE check, not the finite one
    assert driver._client.calls == []


@pytest.mark.parametrize("dtype", ["u16", "i16", "i32", "u32"])
async def test_huge_negative_finite_number_is_rejected_without_crashing(dtype):
    driver = _make_driver(dtype=dtype)

    result = await driver.command("speed", "write", -1e300)

    assert result["ok"] is False and result["status"] == "error"
    assert driver._client.calls == []


async def test_bool_true_is_still_treated_as_one():
    u16 = _make_driver(dtype="u16")
    await _assert_accepted(u16, True, ("write_register", 0, 1, 1))

    f32 = _make_driver(dtype="f32")
    await _assert_accepted(f32, True, ("write_registers", 0, list(struct.unpack(">HH", struct.pack(">f", 1.0))), 1))

    u32 = _make_driver(dtype="u32")
    await _assert_accepted(u32, False, ("write_registers", 0, [0, 0], 1))


async def test_a_device_exception_response_is_still_reported_for_an_in_range_value():
    """The range check sits before the write; a device-side error is still handled as before."""
    class _ErrResponse:
        def isError(self):
            return True

        def __str__(self):
            return "ExceptionResponse(illegal address)"

    driver = _make_driver(dtype="u16")

    async def refusing(addr, value, device_id=None):
        return _ErrResponse()

    driver._client.write_register = refusing

    result = await driver.command("speed", "write", 100)

    assert result["ok"] is False and result["status"] == "error"
    assert "thiết bị từ chối ghi" in result["error"]


# ---------------------------------------------------------------------------
# 6) public paths: /api/command, execute_command, acm `_down`
# ---------------------------------------------------------------------------

def _routed(dtype="u16"):
    driver = _make_driver(dtype=dtype, ch=CH, code="SIM")
    return _Mgr(sim=driver, nodes=()), driver


def test_api_command_returns_the_range_error_dict_unchanged_and_writes_nothing():
    mgr, driver = _routed("u16")

    out = _post(_client(mgr), {"serial": PLC, "channel": CH, "cmd": "write", "value": 70000})

    assert out["ok"] is False and out["status"] == "error" and set(out) == {"ok", "status", "error"}
    assert "0..65535" in out["error"]
    assert driver._client.calls == []


def test_api_command_in_range_value_is_still_written():
    mgr, driver = _routed("u16")

    out = _post(_client(mgr), {"serial": PLC, "channel": CH, "cmd": "write", "value": 65535})

    assert out == {"ok": True, "status": "ok"}
    assert driver._client.calls == [("write_register", 0, 0xFFFF, 1)]


@pytest.mark.parametrize("drivers_only", [False, True])
async def test_execute_command_returns_the_range_error_dict_unchanged(drivers_only):
    mgr, driver = _routed("u16")
    expected = await _make_driver(dtype="u16").command("speed", "write", 70000)

    out = await execute_command(mgr, Command(PLC, CH, "write", 70000, {}, None),
                                drivers_only=drivers_only)

    assert out == expected
    assert out["ok"] is False and out["status"] == "error"
    assert driver._client.calls == []
    assert mgr.queue_calls == []


async def test_execute_command_huge_python_int_writes_nothing():
    """float(10**400) raises OverflowError inside the driver; execute_command turns it into an error
    result. Pre-existing behaviour, pinned so the new check does not regress it into a write."""
    mgr, driver = _routed("u16")

    out = await execute_command(mgr, Command(PLC, CH, "write", 10 ** 400, {}, None))

    assert out["ok"] is False
    assert driver._client.calls == []


# The acm `_down` path: reuse the real chain of tests/test_acm_down.py (Store + AcmNodes +
# SourceManager + AcmConfigWatcher + AcmDown) and swap the sim driver of the source for a REAL
# ModbusDriver with a fake client, so the whole remote-write gate runs and only the driver differs.
from test_acm_down import (  # noqa: E402
    ODOO_CH, ODOO_SERIAL, RAW, SERIAL, approved, cmd_msg, make_rig)  # noqa: F401  (fixtures)


async def _swap_in_modbus(rig, dtype="u16"):
    old = rig.manager.get_driver("plc1")
    await old.stop()
    driver = _make_driver(dtype=dtype, ch=RAW, code="plc1")
    rig.manager._drivers["plc1"] = driver
    return driver


async def test_acm_down_remote_cmd_out_of_range_for_u16_writes_nothing(approved, caplog):
    rig = approved
    driver = await _swap_in_modbus(rig, "u16")

    rig.send(cmd_msg(value=70000))
    await rig.settle()

    assert driver._client.calls == []
    assert [r for r in caplog.records if r.name == MODBUS_LOGGER and r.levelno == logging.WARNING]


async def test_acm_down_remote_cmd_in_range_for_u16_is_written_once(approved):
    rig = approved
    driver = await _swap_in_modbus(rig, "u16")

    rig.send(cmd_msg(value=1234))
    await rig.settle()

    assert driver._client.calls == [("write_register", 0, 1234, 1)]
