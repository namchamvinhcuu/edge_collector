# -*- coding: utf-8 -*-
"""Plan acm-edge-upgrade step 15a, round 2: test TRỰC TIẾP module `command_exec`
(tách từ `inbound_api.api_command`): `parse_command`, `execute_command` và tham số
MỚI `drivers_only` (đường `_down cmd` của hub acm: chỉ lệnh cho nguồn edge tự chạy,
KHÔNG BAO GIỜ đẩy sang node qua `queue_command`).

Hợp đồng qua route nằm ở tests/test_api_command_contract.py (không sửa file đó).
Ở đây dùng lại `_SimRec`/`_Mgr` của file đó: `SourceManager` THẬT + driver `sim`
(không start, chỉ ghi lệnh) - không bao giờ driver không phải sim, không mạng/Store thật.

Lưu ý cho người đọc: execute_command bắt MỌI Exception, kể cả AssertionError - một
stub "không được gọi" mà ném AssertionError sẽ bị nuốt thành {status:error}; vì vậy
các test dưới đây đếm số lần gọi (counter) rồi assert, không dựa vào việc stub ném.
"""
import asyncio
import copy
import dataclasses
import inspect
import logging
import subprocess
import sys
from pathlib import Path

import pytest

import edge_collector.command_exec as command_exec
import edge_collector.inbound_api as inbound_api
from edge_collector.command_exec import Command, execute_command, parse_command

from test_api_command_contract import CH, NCH, NODE, PLC, _Mgr, _SimRec
from test_api_command_contract import _client as _route_client

LOGGER = "edge.inbound_api"
_UNSET = object()
REPO = Path(__file__).resolve().parent.parent

_MISSING = {"ok": False, "status": "error", "error": "thiếu serial hoặc channel"}
_UNKNOWN = {"ok": False, "status": "unknown",
            "error": "thiết bị không trả lời kịp - có thể đã thực thi"}


def _fin(key):
    return {"ok": False, "status": "error", "error": "%s không phải số hữu hạn" % key}


def _notfound(ch, serial):
    return {"ok": False, "status": "error",
            "error": "không tìm thấy kênh %s của %s đang chạy trên edge này" % (ch, serial)}


@pytest.fixture(autouse=True)
def _ring():
    inbound_api._recent_requests.clear()
    yield
    inbound_api._recent_requests.clear()


def _run(coro):
    return asyncio.run(coro)


def _logs(caplog, level):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno == level]


# ===========================================================================
# parse_command
# ===========================================================================

def test_parse_returns_pair_command_xor_error():
    ok = parse_command({"serial": "S", "channel": "c"})
    bad = parse_command({})

    assert isinstance(ok, tuple) and len(ok) == 2
    assert isinstance(ok[0], Command) and ok[1] is None
    assert isinstance(bad, tuple) and len(bad) == 2
    assert bad[0] is None and isinstance(bad[1], dict)


def test_parse_minimal_body_defaults():
    command, err = parse_command({"serial": "S", "channel": "c"})

    assert err is None
    assert command == Command(serial="S", ch="c", cmd="read", value=None, extra={},
                              request_id=None)


def test_parse_full_body_maps_channel_to_ch_and_keeps_every_field():
    body = {"serial": "S1", "channel": "relay", "cmd": "blink", "value": {"a": [1, 2.5]},
            "ms": 30000, "period_ms": 500.5, "request_id": "abc"}

    command, err = parse_command(body)

    assert err is None
    assert command == Command("S1", "relay", "blink", {"a": [1, 2.5]},
                              {"ms": 30000, "period_ms": 500.5}, "abc")


def test_command_dataclass_shape_and_field_order():
    assert dataclasses.is_dataclass(Command)
    assert [f.name for f in dataclasses.fields(Command)] == [
        "serial", "ch", "cmd", "value", "extra", "request_id"]
    assert Command("S", "c", "read", None, {}, None) == Command("S", "c", "read", None, {}, None)


@pytest.mark.parametrize("body", [
    {}, {"channel": "c"}, {"serial": "S"}, {"serial": None, "channel": "c"},
    {"serial": "S", "channel": None}, {"serial": 0, "channel": "c"},
    {"serial": "S", "channel": False}, {"serial": "", "channel": ""},
    {"serial": [], "channel": "c"}, {"serial": "S", "channel": {}},
], ids=["empty", "no-serial", "no-channel", "null-serial", "null-channel", "zero-serial",
        "false-channel", "both-empty", "empty-list-serial", "empty-dict-channel"])
def test_parse_missing_serial_or_channel_exact_error(body):
    assert parse_command(body) == (None, _MISSING)


@pytest.mark.parametrize("serial", [123, ["a"], {"k": 1}, True, 1.5, "  "])
def test_parse_accepts_any_truthy_serial_without_type_check(serial):
    """Characterization: parse_command chỉ kiểm truthiness, không kiểm kiểu."""
    command, err = parse_command({"serial": serial, "channel": "c"})

    assert err is None and command.serial == serial


@pytest.mark.parametrize("cmd_field", [_UNSET, "", None, 0, False, [], {}],
                         ids=["absent", "empty", "null", "zero", "false", "list", "dict"])
def test_parse_cmd_defaults_to_read_for_absent_or_falsy(cmd_field):
    body = {"serial": "S", "channel": "c"}
    if cmd_field is not _UNSET:
        body["cmd"] = cmd_field

    command, err = parse_command(body)

    assert err is None and command.cmd == "read"


@pytest.mark.parametrize("cmd", ["zero", "tare", "WRITE", " read ", "blink"])
def test_parse_keeps_given_cmd_verbatim_no_normalisation(cmd):
    command, _ = parse_command({"serial": "S", "channel": "c", "cmd": cmd})

    assert command.cmd == cmd


@pytest.mark.parametrize("rid,expected", [
    ("a", "a"), (" ", " "), ("r" * 64, "r" * 64), ("é" * 64, "é" * 64),
    ("é" * 65, None), ("r" * 65, None), ("", None),
    (True, None), (1, None), (1.5, None), (["r"], None), ({"a": "b"}, None), (None, None),
    (b"abc", None),
], ids=["len1", "space", "len64", "len64-multibyte", "len65-multibyte", "len65", "empty",
        "bool", "int", "float", "list", "dict", "null", "bytes"])
def test_parse_request_id_only_str_1_to_64_chars(rid, expected):
    command, err = parse_command({"serial": "S", "channel": "c", "request_id": rid})

    assert err is None and command.request_id == expected


def test_parse_request_id_absent_is_none():
    command, _ = parse_command({"serial": "S", "channel": "c"})

    assert command.request_id is None


class _MyInt(int):
    pass


class _MyFloat(float):
    pass


@pytest.mark.parametrize("fields,expected", [
    ({"ms": 10000}, {"ms": 10000}),
    ({"period_ms": 500}, {"period_ms": 500}),
    ({"ms": 0, "period_ms": 0.0}, {"ms": 0, "period_ms": 0.0}),
    ({"ms": -5, "period_ms": 2.5}, {"ms": -5, "period_ms": 2.5}),
    ({"ms": 10 ** 30}, {"ms": 10 ** 30}),
    ({"ms": True}, {}), ({"period_ms": False}, {}),
    ({"ms": True, "period_ms": 500}, {"period_ms": 500}),
    ({"ms": "1000"}, {}), ({"ms": None}, {}), ({"ms": [1]}, {}), ({"period_ms": {"a": 1}}, {}),
    ({"ms": _MyInt(5)}, {}), ({"period_ms": _MyFloat(5.0)}, {}),
    ({}, {}),
], ids=["ms", "period", "zeros", "neg-and-float", "bigint", "bool-ms", "bool-period",
        "bool-ms-keeps-period", "str", "null", "list", "dict", "int-subclass",
        "float-subclass", "none"])
def test_parse_extra_only_ms_and_period_ms_and_only_exact_int_or_float(fields, expected):
    body = {"serial": "S", "channel": "c"}
    body.update(fields)

    command, err = parse_command(body)

    assert err is None and command.extra == expected


def test_parse_other_keys_never_reach_the_command():
    body = {"serial": "S", "channel": "c", "cmd": "on", "value": 1, "brightness": 9,
            "MS": 4, "period": 3, "extra": {"ms": 99}, "timeout": 1, "id": 7}

    command, err = parse_command(body)

    assert err is None
    assert command == Command("S", "c", "on", 1, {}, None)


@pytest.mark.parametrize("value", [None, 0, 0.0, -0.0, 7, -2.5, 1e308, 10 ** 400, "", "abc",
                                   "NaN", "Infinity", True, False, [], {}, [1, "x", None],
                                   {"a": [1, 2.5, None, {"b": "c"}]}],
                         ids=["none", "zero", "zero-f", "neg-zero", "int", "neg-float", "big-float",
                              "huge-int", "empty-str", "str", "str-nan", "str-inf", "true", "false",
                              "empty-list", "empty-dict", "list", "nested"])
def test_parse_finite_values_pass_through_unchanged(value):
    command, err = parse_command({"serial": "S", "channel": "c", "value": value})

    assert err is None
    assert command.value == value and type(command.value) is type(value)


def test_parse_value_key_absent_is_none_and_explicit_falsy_is_kept_not_defaulted():
    assert parse_command({"serial": "S", "channel": "c"})[0].value is None
    assert parse_command({"serial": "S", "channel": "c", "value": 0})[0].value == 0
    assert parse_command({"serial": "S", "channel": "c", "value": False})[0].value is False
    assert parse_command({"serial": "S", "channel": "c", "value": ""})[0].value == ""


_NAN, _INF = float("nan"), float("inf")


@pytest.mark.parametrize("key", ["ms", "period_ms", "value"])
@pytest.mark.parametrize("bad", [_NAN, _INF, -_INF, 1e400, -1e400],
                         ids=["nan", "inf", "-inf", "overflow", "-overflow"])
def test_parse_nonfinite_rejected_with_key_in_message(key, bad):
    body = {"serial": "S", "channel": "c", key: bad}

    assert parse_command(body) == (None, _fin(key))


@pytest.mark.parametrize("nested", [[1, _NAN], {"a": [2, {"b": -_INF}]}, [[1e400]],
                                    {"a": {"b": {"c": [_INF]}}}],
                         ids=["list", "deep-dict", "deep-list", "deeper-dict"])
def test_parse_nonfinite_nested_in_value_rejected_with_value_key(nested):
    assert parse_command({"serial": "S", "channel": "c", "value": nested}) == (None, _fin("value"))


@pytest.mark.parametrize("body,key", [
    ({"value": _NAN, "ms": _NAN}, "ms"),
    ({"ms": _NAN, "value": _NAN}, "ms"),
    ({"value": _INF, "period_ms": _INF}, "period_ms"),
    ({"period_ms": _NAN, "ms": _NAN}, "ms"),
    ({"ms": 5, "period_ms": _NAN, "value": _NAN}, "period_ms"),
    ({"ms": _NAN, "period_ms": _NAN, "value": _NAN}, "ms"),
], ids=["ms-before-value", "ms-before-value-reordered", "period-before-value",
        "ms-before-period", "period-before-value-ms-ok", "all-three"])
def test_parse_error_order_ms_then_period_ms_then_value(body, key):
    body = dict(body, serial="S", channel="c")

    assert parse_command(body) == (None, _fin(key))


@pytest.mark.parametrize("bad", [{"value": _NAN}, {"ms": _INF}, {"period_ms": 1e400},
                                 {"value": [_INF]}], ids=["value", "ms", "period", "value-list"])
@pytest.mark.parametrize("missing", [{"channel": "c"}, {"serial": "S"}, {}],
                         ids=["no-serial", "no-channel", "neither"])
def test_parse_missing_serial_channel_wins_over_nonfinite(missing, bad):
    assert parse_command(dict(missing, **bad)) == (None, _MISSING)


def test_parse_non_number_nonfinite_lookalikes_are_not_rejected():
    """'NaN' kiểu chuỗi / bool không phải số: ms/period_ms bị bỏ (không finite-check),
    value kiểu chuỗi là hợp lệ."""
    command, err = parse_command({"serial": "S", "channel": "c", "ms": "NaN",
                                  "period_ms": "Infinity", "value": "NaN"})

    assert err is None
    assert command.extra == {} and command.value == "NaN"


def test_parse_does_not_mutate_the_body():
    body = {"serial": "S", "channel": "c", "cmd": "on", "ms": 5, "period_ms": 2.5,
            "value": {"a": [1, 2]}, "request_id": "r", "junk": [1]}
    before = copy.deepcopy(body)

    command, err = parse_command(body)

    assert err is None and body == before
    assert list(body) == list(before)


def test_parse_error_paths_do_not_mutate_the_body():
    for body in ({"channel": "c", "value": _NAN}, {"serial": "S", "channel": "c", "ms": _INF}):
        snapshot = dict(body)
        parse_command(body)
        assert body == {k: snapshot[k] for k in snapshot} and list(body) == list(snapshot)


def test_parse_extra_is_a_fresh_dict_not_aliasing_the_body():
    body = {"serial": "S", "channel": "c", "ms": 5}

    command, _ = parse_command(body)
    command.extra["ms"] = 999
    command.extra["added"] = 1

    assert body["ms"] == 5 and "added" not in body
    again, _ = parse_command(body)
    assert again.extra == {"ms": 5} and again.extra is not command.extra


def test_parse_is_pure_no_logging_no_ring(caplog):
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        parse_command({"serial": "S", "channel": "c", "value": 1})
        parse_command({"serial": "S", "channel": "c", "value": _NAN})
        parse_command({})

    assert [r for r in caplog.records if r.name == LOGGER] == []
    assert inbound_api.recent_requests() == []


# ===========================================================================
# execute_command - hành vi mặc định (drivers_only=False) == route
# ===========================================================================

class _Spy(_Mgr):
    """_Mgr (SourceManager thật) + đếm số lần known_node_serials được hỏi."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.known_calls = 0

    def known_node_serials(self):
        self.known_calls += 1
        return super().known_node_serials()


def _cmd(serial=PLC, ch=CH, cmd="write", value=7, extra=None, request_id=None):
    return Command(serial, ch, cmd, value, {} if extra is None else extra, request_id)


def test_signature_drivers_only_defaults_to_false_and_is_keyword_only():
    params = list(inspect.signature(execute_command).parameters.values())

    assert [p.name for p in params] == ["manager", "command", "drivers_only"]
    assert params[2].default is False
    # keyword-only: `execute_command(m, c, False)` by mistake must not silently reopen queue_command
    assert params[2].kind is inspect.Parameter.KEYWORD_ONLY
    assert inspect.iscoroutinefunction(execute_command)


def test_default_driver_path_real_sim_returns_default_result_and_passes_ch_cmd_value():
    mgr = _Spy(sim=_SimRec(), nodes=())

    out = _run(execute_command(mgr, _cmd(cmd="zero", value=None)))

    assert out == {"ok": True, "status": "ok"}
    assert mgr._drivers["SIM"].calls == [(CH, "zero", None)]
    assert mgr.queue_calls == [] and mgr.driver_lookups == [(PLC, CH)]


@pytest.mark.parametrize("result", [
    {"ok": False, "status": "error", "error": "x", "detail": {"k": [1, 2]}, "v": 3.5},
    {"ok": True}, {"status": "weird"}, None, [1, "two"],
], ids=["rich-dict", "ok-only", "no-ok", "none", "list"])
@pytest.mark.parametrize("drivers_only", [False, True])
def test_driver_result_returned_verbatim(result, drivers_only):
    mgr = _Spy(sim=_SimRec(result=result), nodes=())

    out = _run(execute_command(mgr, _cmd(), drivers_only=drivers_only))

    assert out == result
    if isinstance(result, dict):
        assert out is result            # chính object driver trả, không copy/chuẩn hoá
    assert mgr.queue_calls == []


@pytest.mark.parametrize("result", [
    {"ok": False, "status": "unknown", "error": "node không ACK", "extra": [1]},
    {"ok": True, "status": "ok", "error": None, "detail": "d"}, None,
], ids=["unknown", "ok", "none"])
def test_default_node_path_returns_queue_command_result_verbatim_with_exact_kwargs(result):
    mgr = _Spy(queue_result=result)

    out = _run(execute_command(mgr, _cmd(NODE, NCH, "blink", 3, {"ms": 40}, "rid")))

    assert out == result
    assert mgr.queue_calls == [{"serial": NODE, "ch": NCH, "cmd": "blink", "value": 3,
                                "extra": {"ms": 40}, "request_id": "rid"}]
    assert mgr.driver_lookups == [(NODE, NCH)] and mgr.known_calls == 1


def test_driver_path_never_receives_extra_or_request_id():
    sim = _SimRec()
    mgr = _Spy(sim=sim, nodes=())

    _run(execute_command(mgr, _cmd(extra={"ms": 1, "period_ms": 2}, request_id="r")))

    assert sim.calls == [(CH, "write", 7)]


def test_default_precedence_driver_wins_over_known_node_serial():
    sim = _SimRec(result={"who": "driver"})
    mgr = _Spy(sim=sim, nodes=(PLC,), queue_result={"who": "node"})

    out = _run(execute_command(mgr, _cmd()))

    assert out == {"who": "driver"} and mgr.queue_calls == []
    assert mgr.known_calls == 0           # driver tìm thấy -> không hỏi node


def test_default_same_serial_other_channel_falls_to_node():
    sim = _SimRec()
    mgr = _Spy(sim=sim, nodes=(PLC,), queue_result={"who": "node"})

    assert _run(execute_command(mgr, _cmd(ch="other"))) == {"who": "node"}
    assert sim.calls == [] and [c["ch"] for c in mgr.queue_calls] == ["other"]


def test_default_not_found_exact_error_and_nothing_logged(caplog):
    mgr = _Spy(sim=_SimRec(), nodes=(NODE,))

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, _cmd("GHOST", "cx")))

    assert out == _notfound("cx", "GHOST")
    assert mgr.queue_calls == [] and mgr._drivers["SIM"].calls == []
    assert [r for r in caplog.records if r.name == LOGGER] == []


def test_execute_does_not_write_the_recent_requests_ring():
    mgr = _Spy(sim=_SimRec(), nodes=(NODE,))

    _run(execute_command(mgr, _cmd()))
    _run(execute_command(mgr, _cmd(NODE, NCH)))
    _run(execute_command(mgr, _cmd("GHOST", "cx")))

    assert inbound_api.recent_requests() == []


def test_execute_does_not_validate_value_nan_goes_straight_to_driver():
    """Việc kiểm hữu hạn là của parse_command; execute_command tin Command đã hợp lệ."""
    sim = _SimRec()
    mgr = _Spy(sim=sim, nodes=())

    _run(execute_command(mgr, _cmd(value=_NAN)))

    assert len(sim.calls) == 1 and sim.calls[0][2] != sim.calls[0][2]    # NaN != NaN


def test_execute_passes_command_extra_object_through_unchanged_even_none():
    mgr = _Spy()
    c = Command(NODE, NCH, "read", None, None, None)

    _run(execute_command(mgr, c))

    assert mgr.queue_calls[0]["extra"] is None and mgr.queue_calls[0]["request_id"] is None


# --- Command dựng tay: serial rỗng / lạ ---------------------------------

def test_hand_built_empty_serial_and_channel_not_found_with_exact_message():
    mgr = _Spy(sim=_SimRec(), nodes=(NODE,))

    out = _run(execute_command(mgr, Command("", "", "read", None, {}, None)))

    assert out == {"ok": False, "status": "error",
                   "error": "không tìm thấy kênh  của  đang chạy trên edge này"}
    assert mgr.driver_lookups == [("", "")] and mgr.queue_calls == []


def test_hand_built_empty_serial_that_is_a_known_node_is_queued_no_validation_here():
    mgr = _Spy(nodes=("",))

    out = _run(execute_command(mgr, Command("", "c", "read", None, {}, None)))

    assert out["ok"] is True
    assert [c["serial"] for c in mgr.queue_calls] == [""]


@pytest.mark.parametrize("serial,ch", [(None, None), (123, 4), ("Đèn-1", "kênh/1"), ("a b", "c\n")],
                         ids=["none", "ints", "unicode", "whitespace"])
def test_hand_built_odd_serial_and_channel_are_reported_via_percent_s(serial, ch):
    mgr = _Spy(nodes=())

    out = _run(execute_command(mgr, Command(serial, ch, "read", None, {}, None)))

    assert out == _notfound(ch, serial)
    assert mgr.driver_lookups == [(serial, ch)]


# --- lỗi / timeout / log ---------------------------------------------------

def _failing(path, exc):
    if path == "driver":
        mgr = _Spy(sim=_SimRec(exc=exc), nodes=())
        return mgr, _cmd(PLC, CH, "tare")
    mgr = _Spy(queue_exc=exc)
    return mgr, _cmd(NODE, NCH, "tare")


@pytest.mark.parametrize("drivers_only", [False, True])
def test_timeout_from_driver_is_unknown_with_one_warning_no_error(drivers_only, caplog):
    mgr, command = _failing("driver", TimeoutError("modbus read timed out"))

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, command, drivers_only=drivers_only))

    assert out == _UNKNOWN
    warnings = _logs(caplog, logging.WARNING)
    assert len(warnings) == 1
    msg = warnings[0].getMessage()
    assert "tare" in msg and PLC in msg and CH in msg
    assert _logs(caplog, logging.ERROR) == []


def test_timeout_from_queue_command_is_unknown_with_one_warning(caplog):
    mgr, command = _failing("node", TimeoutError())

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, command))

    assert out == _UNKNOWN
    assert len(_logs(caplog, logging.WARNING)) == 1 and _logs(caplog, logging.ERROR) == []


@pytest.mark.parametrize("drivers_only", [False, True])
def test_timeout_in_driver_lookup_is_unknown(drivers_only):
    mgr = _Spy(sim=_SimRec(), lookup_exc=TimeoutError())

    assert _run(execute_command(mgr, _cmd(), drivers_only=drivers_only)) == _UNKNOWN


@pytest.mark.parametrize("drivers_only", [False, True])
@pytest.mark.parametrize("exc", [RuntimeError("modbus boom"), ValueError("hỏng"),
                                 ConnectionResetError("reset"), KeyError("k"), RuntimeError()],
                         ids=["runtime", "value-vi", "oserror-not-timeout", "keyerror", "no-message"])
def test_driver_exception_is_error_str_exc_with_one_error_log_and_traceback(exc, drivers_only,
                                                                            caplog):
    mgr, command = _failing("driver", exc)

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, command, drivers_only=drivers_only))

    assert out == {"ok": False, "status": "error", "error": str(exc)[:200]}
    errors = _logs(caplog, logging.ERROR)
    assert len(errors) == 1
    assert errors[0].exc_info is not None and errors[0].exc_info[1] is exc
    msg = errors[0].getMessage()
    assert "tare" in msg and PLC in msg and CH in msg
    assert _logs(caplog, logging.WARNING) == []


def test_queue_command_exception_is_error_with_one_error_log(caplog):
    exc = RuntimeError("queue boom")
    mgr, command = _failing("node", exc)

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, command))

    assert out == {"ok": False, "status": "error", "error": "queue boom"}
    errors = _logs(caplog, logging.ERROR)
    assert len(errors) == 1 and errors[0].exc_info[1] is exc


@pytest.mark.parametrize("drivers_only", [False, True])
@pytest.mark.parametrize("n,expected", [(199, 199), (200, 200), (201, 200), (300, 200)])
def test_error_message_truncated_to_200_chars_in_both_modes(n, expected, drivers_only):
    msg = "".join(chr(0x41 + (i % 26)) for i in range(n))
    mgr, command = _failing("driver", RuntimeError(msg))

    out = _run(execute_command(mgr, command, drivers_only=drivers_only))

    assert out == {"ok": False, "status": "error", "error": msg[:200]}
    assert len(out["error"]) == expected


def test_error_truncation_counts_characters_not_bytes():
    mgr, command = _failing("node", RuntimeError("ệ" * 250))

    assert _run(execute_command(mgr, command))["error"] == "ệ" * 200


def test_exception_in_driver_lookup_and_in_known_node_serials_is_caught_as_error(caplog):
    exc1, exc2 = RuntimeError("lookup hỏng"), RuntimeError("nodes hỏng")

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out1 = _run(execute_command(_Spy(sim=_SimRec(), lookup_exc=exc1), _cmd()))
        out2 = _run(execute_command(_Spy(nodes_exc=exc2), _cmd("GHOST", "cx")))

    assert out1 == {"ok": False, "status": "error", "error": "lookup hỏng"}
    assert out2 == {"ok": False, "status": "error", "error": "nodes hỏng"}
    assert len(_logs(caplog, logging.ERROR)) == 2


def test_logger_name_is_edge_inbound_api_and_shared_with_the_route_module():
    assert command_exec._logger.name == LOGGER
    assert command_exec._logger is inbound_api._logger


def test_cancelled_error_is_not_swallowed():
    """asyncio.CancelledError là BaseException: không được bị except Exception bắt."""

    class _Cancelling(_SimRec):
        async def command(self, channel_code, cmd, value=None):
            raise asyncio.CancelledError()

    mgr = _Spy(sim=_Cancelling(), nodes=())

    with pytest.raises(asyncio.CancelledError):
        _run(execute_command(mgr, _cmd()))


# ===========================================================================
# drivers_only=True
# ===========================================================================

def test_drivers_only_never_queues_even_when_serial_is_a_known_node(caplog):
    mgr = _Spy(nodes=(NODE,), queue_result={"who": "node"})

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, _cmd(NODE, NCH, "blink", 1, {"ms": 5}, "rid"), drivers_only=True))

    assert out == _notfound(NCH, NODE)
    assert mgr.queue_calls == []
    assert mgr.known_calls == 0
    assert [r for r in caplog.records if r.name == LOGGER] == []


def test_drivers_only_not_found_even_if_driver_lookup_returns_none_and_node_known():
    mgr = _Spy(sim=_SimRec(), nodes=(PLC,), queue_result={"who": "node"})

    out = _run(execute_command(mgr, _cmd(PLC, "unrouted-channel"), drivers_only=True))

    assert out == _notfound("unrouted-channel", PLC)
    assert mgr.queue_calls == [] and mgr._drivers["SIM"].calls == []
    assert mgr.driver_lookups == [(PLC, "unrouted-channel")]


@pytest.mark.parametrize("flag", [True, False])
def test_drivers_only_given_positionally_is_refused_not_silently_ignored(flag):
    mgr = _Spy(nodes=(NODE,))

    with pytest.raises(TypeError):
        _run(execute_command(mgr, _cmd(NODE, NCH), flag))

    assert mgr.queue_calls == [] and mgr.driver_lookups == []   # nothing ran


def test_drivers_only_does_not_consult_known_node_serials_at_all():
    """Stub ném lỗi trong known_node_serials: nếu bị gọi, execute_command sẽ nuốt thành
    status:error - nên assert vừa counter==0 vừa kết quả là not-found (không phải error)."""
    mgr = _Spy(nodes_exc=RuntimeError("known_node_serials must not be hit"))

    out = _run(execute_command(mgr, _cmd("GHOST", "cx"), drivers_only=True))

    assert mgr.known_calls == 0
    assert out == _notfound("cx", "GHOST")


def test_contrast_default_mode_does_consult_known_node_serials():
    mgr = _Spy(nodes_exc=RuntimeError("hit"))

    out = _run(execute_command(mgr, _cmd("GHOST", "cx")))

    assert mgr.known_calls == 1
    assert out == {"ok": False, "status": "error", "error": "hit"}


def test_drivers_only_existing_driver_still_runs_and_is_verbatim_without_node_lookup():
    sim = _SimRec(result={"ok": True, "status": "ok", "who": "driver", "n": [1]})
    mgr = _Spy(sim=sim, nodes=(PLC,), queue_result={"who": "node"})

    out = _run(execute_command(mgr, _cmd(cmd="zero", value=None), drivers_only=True))

    assert out == {"ok": True, "status": "ok", "who": "driver", "n": [1]}
    assert sim.calls == [(CH, "zero", None)]
    assert mgr.queue_calls == [] and mgr.known_calls == 0
    assert mgr.driver_lookups == [(PLC, CH)]


def test_drivers_only_real_sim_default_result():
    mgr = _Spy(sim=_SimRec(), nodes=())

    assert _run(execute_command(mgr, _cmd(), drivers_only=True)) == {"ok": True, "status": "ok"}


def test_drivers_only_driver_lookup_exception_is_error_and_node_still_not_consulted(caplog):
    exc = RuntimeError("lookup hỏng")
    mgr = _Spy(sim=_SimRec(), nodes=(NODE,), lookup_exc=exc)

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _run(execute_command(mgr, _cmd(), drivers_only=True))

    assert out == {"ok": False, "status": "error", "error": "lookup hỏng"}
    assert mgr.known_calls == 0 and mgr.queue_calls == []
    assert len(_logs(caplog, logging.ERROR)) == 1


def test_drivers_only_with_queue_that_would_raise_is_never_reached():
    mgr = _Spy(nodes=(NODE,), queue_exc=RuntimeError("queue must not be hit"))

    out = _run(execute_command(mgr, _cmd(NODE, NCH), drivers_only=True))

    assert out == _notfound(NCH, NODE) and mgr.queue_calls == []


def test_drivers_only_with_queue_that_would_timeout_is_not_unknown():
    mgr = _Spy(nodes=(NODE,), queue_exc=TimeoutError())

    out = _run(execute_command(mgr, _cmd(NODE, NCH), drivers_only=True))

    assert out == _notfound(NCH, NODE)


def test_drivers_only_same_command_default_vs_true_differs_only_on_the_node_branch():
    cmd_node = _cmd(NODE, NCH)
    m_default, m_only = _Spy(queue_result={"who": "node"}), _Spy(queue_result={"who": "node"})

    assert _run(execute_command(m_default, cmd_node)) == {"who": "node"}
    assert _run(execute_command(m_only, cmd_node, drivers_only=True)) == _notfound(NCH, NODE)
    assert len(m_default.queue_calls) == 1 and m_only.queue_calls == []


# ===========================================================================
# route: `_log_request` nằm GIỮA parse và dispatch (ring đã có hàng khi lệnh đang chạy)
# ===========================================================================

def _post_json(client, body):
    resp = client.post("/api/command", json=body)
    assert resp.status_code == 200
    return resp.json()


def test_route_ring_row_already_exists_while_the_driver_command_is_running():
    seen = []

    class _Snapshotting(_SimRec):
        async def command(self, channel_code, cmd, value=None):
            seen.append(inbound_api.recent_requests())
            return await super().command(channel_code, cmd, value)

    mgr = _Mgr(sim=_Snapshotting(), nodes=())

    _post_json(_route_client(mgr), {"serial": PLC, "channel": CH, "cmd": "zero"})

    assert len(seen) == 1 and len(seen[0]) == 1
    assert seen[0][0]["endpoint"] == "/api/command" and seen[0][0]["cmd"] == "zero"


def test_route_ring_row_already_exists_while_queue_command_is_running():
    seen = []

    class _SnapshottingMgr(_Mgr):
        async def queue_command(self, serial, ch, cmd, value, timeout=8.0, extra=None,
                                request_id=None):
            seen.append(inbound_api.recent_requests())
            return await super().queue_command(serial, ch, cmd, value, timeout, extra, request_id)

    mgr = _SnapshottingMgr()

    _post_json(_route_client(mgr), {"serial": NODE, "channel": NCH, "cmd": "on"})

    assert len(seen) == 1 and len(seen[0]) == 1 and seen[0][0]["serial"] == NODE


def test_route_ring_row_survives_a_failing_dispatch():
    mgr = _Mgr(sim=_SimRec(exc=RuntimeError("boom")), nodes=())

    out = _post_json(_route_client(mgr), {"serial": PLC, "channel": CH})

    assert out["status"] == "error"
    assert len(inbound_api.recent_requests()) == 1


def test_route_uses_default_drivers_only_node_commands_still_reach_queue_command():
    mgr = _Mgr(queue_result={"who": "node"})

    out = _post_json(_route_client(mgr), {"serial": NODE, "channel": NCH, "ms": 5})

    assert out == {"who": "node"}
    assert mgr.queue_calls[0]["extra"] == {"ms": 5}


# ===========================================================================
# module độc lập với web stack
# ===========================================================================

def test_command_exec_imports_without_fastapi_starlette_or_inbound_api():
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "import edge_collector.command_exec; "
        "bad = sorted(m for m in sys.modules if m.split('.')[0] in "
        "('fastapi', 'starlette', 'pydantic', 'uvicorn', 'anyio', 'httpx') "
        "or m == 'edge_collector.inbound_api'); "
        "ours = sorted(m for m in sys.modules if m.split('.')[0] == 'edge_collector'); "
        "print('BAD=%r' % bad); print('OURS=%r' % ours)")
    proc = subprocess.run([sys.executable, "-I", "-c", code, str(REPO)], capture_output=True,
                          text=True, timeout=60, cwd=str(REPO / "tests"))

    assert proc.returncode == 0, proc.stderr
    assert "BAD=[]" in proc.stdout, proc.stdout
    assert "OURS=['edge_collector', 'edge_collector.command_exec']" in proc.stdout, proc.stdout


def test_command_exec_source_has_no_web_stack_import():
    src = (REPO / "edge_collector" / "command_exec.py").read_text(encoding="utf-8")
    imports = [ln.strip() for ln in src.splitlines()
               if ln.startswith(("import ", "from "))]

    assert not [i for i in imports if any(w in i for w in ("fastapi", "starlette", "inbound_api",
                                                           "pydantic", "uvicorn"))]
