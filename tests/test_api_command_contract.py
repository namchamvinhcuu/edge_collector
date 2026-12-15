# -*- coding: utf-8 -*-
"""Characterization (Plan acm-edge-upgrade step 15a, round 1): hợp đồng HIỆN TẠI
của `POST /api/command` (inbound_api.api_command), viết TRƯỚC khi tách phần thực
thi lệnh sang module dùng chung - phải xanh trên code hiện tại và vẫn xanh
NGUYÊN VĂN sau khi tách (zero behaviour change).

Bổ sung cho tests/test_downlink_command.py, tests/test_inbound_api.py,
tests/test_downlink_hmac.py (KHÔNG lặp lại những gì đã chốt ở đó, trừ khi thêm
một chiều mới: thông điệp lỗi nguyên văn, thứ tự kiểm tra, ring-buffer
recent_requests, log, tiền ưu tiên driver/node).

Dùng `SourceManager` THẬT (định tuyến driver_for_channel/known_node_serials
thật) + driver `sim` (không khởi động, chỉ ghi lại lệnh) - KHÔNG bao giờ dựng
driver không phải sim, không chạm mạng/thiết bị/Store thật. Nhánh node dùng
chính SourceManager đó nhưng `queue_command` được thay bằng bản ghi lại (không
cần MQTT/node thật).
"""
import json
import logging
import time

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.inbound_api as inbound_api
from edge_collector.config import settings
from edge_collector.drivers.sim import SimDriver
from edge_collector.manager import SourceManager

from downlink_signing import DownlinkSigner, KeyStore

LOGGER = "edge.inbound_api"
_UNSET = object()

# serial/channel mà sim driver được gắn vào (qua _route của SourceManager thật).
PLC, CH = "PLC1", "c1"
NODE, NCH = "NODE1", "relay_red"


class _SimRec(SimDriver):
    """Driver sim THẬT (chưa start) - chỉ ghi lại lệnh nhận được và có thể được
    bảo trả giá trị/ném lỗi tùy ý; mặc định trả kết quả thật của SimDriver."""

    def __init__(self, result=_UNSET, exc=None):
        super().__init__({"code": "SIM"}, [{"code": CH}], lambda *a, **k: None)
        self.result = result
        self.exc = exc
        self.calls = []

    async def command(self, channel_code, cmd, value=None):
        self.calls.append((channel_code, cmd, value))
        if self.exc is not None:
            raise self.exc
        if self.result is not _UNSET:
            return self.result
        return await super().command(channel_code, cmd, value)


class _Mgr(SourceManager):
    """SourceManager thật; định tuyến thật. queue_command + các hàm tra cứu
    được bọc để ghi lại / ném lỗi theo yêu cầu."""

    def __init__(self, sim=None, nodes=(NODE,), queue_result=_UNSET, queue_exc=None,
                 lookup_exc=None, nodes_exc=None):
        super().__init__(on_value=lambda *a, **k: None)
        if sim is not None:
            self._drivers["SIM"] = sim
            self._route[(PLC, CH)] = "SIM"
        for n in nodes:
            self.touch_node(n)
        self.queue_result = ({"ok": True, "status": "ok", "error": None}
                             if queue_result is _UNSET else queue_result)
        self.queue_exc = queue_exc
        self.lookup_exc = lookup_exc
        self.nodes_exc = nodes_exc
        self.queue_calls = []
        self.driver_lookups = []

    def driver_for_channel(self, serial, ch_code):
        self.driver_lookups.append((serial, ch_code))
        if self.lookup_exc is not None:
            raise self.lookup_exc
        return super().driver_for_channel(serial, ch_code)

    def known_node_serials(self):
        if self.nodes_exc is not None:
            raise self.nodes_exc
        return super().known_node_serials()

    async def queue_command(self, serial, ch, cmd, value, timeout=8.0, extra=None,
                            request_id=None):
        self.queue_calls.append({"serial": serial, "ch": ch, "cmd": cmd, "value": value,
                                 "extra": extra, "request_id": request_id})
        if self.queue_exc is not None:
            raise self.queue_exc
        return self.queue_result

    def untouched(self):
        sim = self._drivers.get("SIM")
        return (self.queue_calls == [] and self.driver_lookups == []
                and (sim is None or sim.calls == []))


@pytest.fixture(autouse=True)
def _ring():
    """recent_requests là deque module-level dùng chung cả tiến trình pytest."""
    inbound_api._recent_requests.clear()
    yield
    inbound_api._recent_requests.clear()


def _client(manager, signed=True, headers=True):
    app = FastAPI()
    app.include_router(inbound_api.router)
    app.state.manager = manager
    app.state.store = KeyStore()
    hdr = {"X-Edge-Code": settings.edge_code} if headers is True else (headers or {})
    client = TestClient(app, headers=hdr)
    if signed:
        client.auth = DownlinkSigner()
    return client


def _post(client, body, content_type="application/json"):
    """body: dict -> json.dumps; str/bytes -> gửi thô (để có NaN/1e400/JSON hỏng)."""
    if isinstance(body, dict):
        raw = json.dumps(body).encode()
    elif isinstance(body, str):
        raw = body.encode()
    else:
        raw = body
    resp = client.post("/api/command", content=raw, headers={"Content-Type": content_type})
    assert resp.status_code == 200
    return resp.json()


def _ring_fields():
    """recent_requests() bỏ ts - chỉ còn endpoint + các field truyền vào."""
    rows = inbound_api.recent_requests()
    for r in rows:
        assert isinstance(r.pop("ts"), float)
    return rows


def _world(path, **kw):
    """path 'driver' -> (client, manager, serial, ch) gọi sim driver;
    'node' -> gọi nhánh queue_command."""
    if path == "driver":
        mgr = _Mgr(sim=_SimRec(), nodes=(), **kw)
        return _client(mgr), mgr, PLC, CH
    mgr = _Mgr(**kw)
    return _client(mgr), mgr, NODE, NCH


def _base(serial, ch, **extra):
    return dict({"serial": serial, "channel": ch, "cmd": "write", "value": 7}, **extra)


def _logs(caplog, level):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno == level]


# ---------------------------------------------------------------------------
# (1) body không phải JSON / không phải object
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw", [b"{not-json", b"", b'{"serial": ', b"\xff\xfe{", b"NaN-ish"],
                         ids=["garbage", "empty", "truncated", "bad-utf8", "bare-word"])
def test_invalid_json_body_exact_error_and_nothing_touched(raw):
    mgr = _Mgr(sim=_SimRec())

    out = _post(_client(mgr), raw)

    assert out == {"ok": False, "status": "error", "error": "body không phải JSON hợp lệ"}
    assert mgr.untouched()
    assert inbound_api.recent_requests() == []


@pytest.mark.parametrize("raw", ["[1, 2]", '"s"', "42", "null", "true", "1.5"],
                         ids=["list", "str", "int", "null", "true", "float"])
def test_non_object_json_body_exact_error_and_nothing_touched(raw):
    mgr = _Mgr(sim=_SimRec())

    out = _post(_client(mgr), raw)

    assert out == {"ok": False, "status": "error", "error": "body phải là JSON object"}
    assert mgr.untouched()
    assert inbound_api.recent_requests() == []


def test_content_type_is_not_checked_json_object_with_text_plain_is_dispatched():
    mgr = _Mgr(sim=_SimRec())

    out = _post(_client(mgr), _base(PLC, CH), content_type="text/plain")

    assert out == {"ok": True, "status": "ok"}
    assert mgr._drivers["SIM"].calls == [(CH, "write", 7)]


# ---------------------------------------------------------------------------
# (2)(3) thiếu serial/channel; cmd mặc định; thứ tự kiểm tra
# ---------------------------------------------------------------------------

_MISSING = {"ok": False, "status": "error", "error": "thiếu serial hoặc channel"}


@pytest.mark.parametrize("body", [
    {},
    {"channel": CH},
    {"serial": PLC},
    {"serial": None, "channel": CH},
    {"serial": PLC, "channel": None},
    {"serial": 0, "channel": CH},
    {"serial": PLC, "channel": False},
    {"serial": "", "channel": ""},
], ids=["empty", "no-serial", "no-channel", "null-serial", "null-channel",
        "zero-serial", "false-channel", "both-empty"])
def test_missing_serial_or_channel_exact_error_nothing_touched(body):
    mgr = _Mgr(sim=_SimRec())

    out = _post(_client(mgr), body)

    assert out == _MISSING
    assert mgr.untouched()
    assert inbound_api.recent_requests() == []


@pytest.mark.parametrize("bad", [
    '"value": NaN', '"value": [Infinity]', '"ms": NaN', '"period_ms": 1e400',
], ids=["value-nan", "value-list-inf", "ms-nan", "period-overflow"])
@pytest.mark.parametrize("missing", ['"channel": "c1"', '"serial": "PLC1"', '"x": 1'],
                         ids=["no-serial", "no-channel", "neither"])
def test_missing_serial_channel_is_answered_before_the_finite_check(missing, bad):
    mgr = _Mgr(sim=_SimRec())
    raw = '{%s, %s}' % (missing, bad)

    out = _post(_client(mgr), raw)

    assert out == _MISSING
    assert mgr.untouched() and inbound_api.recent_requests() == []


@pytest.mark.parametrize("cmd_field", ['', '"cmd": ""', '"cmd": null', '"cmd": 0',
                                        '"cmd": false'],
                         ids=["absent", "empty", "null", "zero", "false"])
@pytest.mark.parametrize("path", ["driver", "node"])
def test_cmd_defaults_to_read_for_absent_or_falsy(path, cmd_field):
    client, mgr, serial, ch = _world(path)
    raw = '{"serial": "%s", "channel": "%s"%s}' % (serial, ch, ", " + cmd_field if cmd_field else "")

    _post(client, raw)

    if path == "driver":
        assert mgr._drivers["SIM"].calls == [(ch, "read", None)]
    else:
        assert [c["cmd"] for c in mgr.queue_calls] == ["read"]
    assert _ring_fields() == [{"endpoint": "/api/command", "serial": serial, "ch": ch,
                               "cmd": "read"}]


# ---------------------------------------------------------------------------
# (4) finite check
# ---------------------------------------------------------------------------

_LITS = ["NaN", "Infinity", "-Infinity", "1e400", "-1e400"]


@pytest.mark.parametrize("path", ["driver", "node"])
@pytest.mark.parametrize("key", ["value", "ms", "period_ms"])
@pytest.mark.parametrize("lit", _LITS)
def test_nonfinite_rejected_with_exact_error_manager_never_called_ring_empty(path, key, lit):
    client, mgr, serial, ch = _world(path)
    raw = '{"serial": "%s", "channel": "%s", "cmd": "write", "%s": %s}' % (serial, ch, key, lit)

    out = _post(client, raw)

    assert out == {"ok": False, "status": "error", "error": "%s không phải số hữu hạn" % key}
    assert mgr.untouched()
    assert inbound_api.recent_requests() == []


@pytest.mark.parametrize("raw_value", ["[1, NaN]", '{"a": [2, {"b": -Infinity}]}', "[[1e400]]"],
                         ids=["list", "deep-dict", "deep-list"])
@pytest.mark.parametrize("path", ["driver", "node"])
def test_nonfinite_nested_in_value_rejected_with_value_key(path, raw_value):
    client, mgr, serial, ch = _world(path)
    raw = '{"serial": "%s", "channel": "%s", "value": %s}' % (serial, ch, raw_value)

    out = _post(client, raw)

    assert out == {"ok": False, "status": "error", "error": "value không phải số hữu hạn"}
    assert mgr.untouched() and inbound_api.recent_requests() == []


@pytest.mark.parametrize("fields,key", [
    ('"value": NaN, "ms": NaN', "ms"),
    ('"ms": NaN, "value": NaN', "ms"),
    ('"value": Infinity, "period_ms": Infinity', "period_ms"),
    ('"period_ms": NaN, "ms": NaN', "ms"),
    ('"ms": 5, "period_ms": NaN, "value": NaN', "period_ms"),
], ids=["ms-before-value", "ms-before-value-reordered", "period-before-value",
        "ms-before-period", "period-before-value-ms-ok"])
def test_extras_are_checked_before_value_and_ms_before_period_ms(fields, key):
    mgr = _Mgr()
    raw = '{"serial": "NODE1", "channel": "relay_red", %s}' % fields

    out = _post(_client(mgr), raw)

    assert out == {"ok": False, "status": "error", "error": "%s không phải số hữu hạn" % key}
    assert mgr.untouched() and inbound_api.recent_requests() == []


def test_string_typed_nonfinite_literals_are_not_numbers_and_pass():
    """'NaN' kiểu chuỗi trong ms/period_ms bị bỏ khỏi extra (không phải số) nên
    không bị finite check; 'NaN' kiểu chuỗi trong value là chuỗi hợp lệ."""
    mgr = _Mgr()

    out = _post(_client(mgr), _base(NODE, NCH, ms="NaN", period_ms="Infinity", value="NaN"))

    assert out["ok"] is True
    assert mgr.queue_calls == [{"serial": NODE, "ch": NCH, "cmd": "write", "value": "NaN",
                                "extra": {}, "request_id": None}]


def test_finite_values_pass_and_are_recorded_once():
    client, mgr, serial, ch = _world("node")

    _post(client, '{"serial": "NODE1", "channel": "relay_red", "ms": 1.5e3, "value": -0.0}')

    assert len(mgr.queue_calls) == 1
    assert mgr.queue_calls[0]["extra"] == {"ms": 1500.0}
    assert len(inbound_api.recent_requests()) == 1


# ---------------------------------------------------------------------------
# (5) request_id
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("rid,expected", [
    ("a", "a"), (" ", " "), ("r" * 64, "r" * 64), ("é" * 64, "é" * 64),
    ("é" * 65, None), ("r" * 65, None), ("r" * 1000, None), ("", None),
    (True, None), (1, None), (1.5, None), (["r"], None), ({"a": "b"}, None), (None, None),
], ids=["len1", "space", "len64", "len64-multibyte-chars", "len65-multibyte-chars", "len65",
        "len1000", "empty", "bool", "int", "float", "list", "dict", "null"])
def test_request_id_forwarded_only_as_str_1_to_64_chars(rid, expected):
    client, mgr, serial, ch = _world("node")

    _post(client, _base(serial, ch, request_id=rid))

    assert [c["request_id"] for c in mgr.queue_calls] == [expected]


def test_request_id_key_absent_is_none():
    client, mgr, serial, ch = _world("node")

    _post(client, {"serial": serial, "channel": ch})

    assert [c["request_id"] for c in mgr.queue_calls] == [None]


# ---------------------------------------------------------------------------
# (6) extra
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fields,expected", [
    ({"ms": 10000}, {"ms": 10000}),
    ({"period_ms": 500}, {"period_ms": 500}),
    ({"ms": 0, "period_ms": 0.0}, {"ms": 0, "period_ms": 0.0}),
    ({"ms": -5, "period_ms": 2.5}, {"ms": -5, "period_ms": 2.5}),
    ({"ms": True}, {}), ({"period_ms": False}, {}), ({"ms": True, "period_ms": 500}, {"period_ms": 500}),
    ({"ms": "1000"}, {}), ({"ms": None}, {}), ({"ms": [1]}, {}), ({"period_ms": {"a": 1}}, {}),
    ({}, {}),
], ids=["ms", "period", "zeros", "neg-and-float", "bool-ms", "bool-period", "bool-ms-keeps-period",
        "str", "null", "list", "dict", "none"])
def test_extra_only_ms_and_period_ms_and_only_int_or_float(fields, expected):
    client, mgr, serial, ch = _world("node")

    _post(client, _base(serial, ch, **fields))

    assert [c["extra"] for c in mgr.queue_calls] == [expected]


def test_other_body_keys_are_never_forwarded_as_extra_or_anywhere_else():
    client, mgr, serial, ch = _world("node")

    _post(client, _base(serial, ch, ms=1, brightness=9, color="red", period=3, MS=4,
                        extra={"ms": 99}, timeout=1))

    assert mgr.queue_calls == [{"serial": serial, "ch": ch, "cmd": "write", "value": 7,
                                "extra": {"ms": 1}, "request_id": None}]


def test_driver_path_receives_only_channel_cmd_value_never_extra_or_request_id():
    client, mgr, serial, ch = _world("driver")

    _post(client, _base(serial, ch, ms=1000, period_ms=50, request_id="rid-1"))

    assert mgr._drivers["SIM"].calls == [(ch, "write", 7)]
    assert mgr.queue_calls == []


# ---------------------------------------------------------------------------
# (7) dispatch
# ---------------------------------------------------------------------------

def test_driver_path_with_real_sim_driver_returns_its_default_result():
    client, mgr, serial, ch = _world("driver")

    out = _post(client, {"serial": serial, "channel": ch, "cmd": "zero"})

    assert out == {"ok": True, "status": "ok"}
    assert mgr._drivers["SIM"].calls == [(ch, "zero", None)]
    assert mgr.queue_calls == []
    assert mgr.driver_lookups == [(serial, ch)]


@pytest.mark.parametrize("result", [
    {"ok": False, "status": "error", "error": "x", "detail": {"k": [1, 2]}, "v": 3.5},
    {"ok": True},
    {"status": "weird"},
    None,
    [1, "two"],
], ids=["rich-dict", "ok-only", "no-ok", "none", "list"])
def test_driver_result_is_returned_verbatim_not_normalised(result):
    mgr = _Mgr(sim=_SimRec(result=result), nodes=())

    out = _post(_client(mgr), _base(PLC, CH))

    assert out == result
    assert mgr.queue_calls == []


@pytest.mark.parametrize("result", [
    {"ok": False, "status": "unknown", "error": "node không ACK", "extra": [1]},
    {"ok": True, "status": "ok", "error": None, "detail": "d"},
    None,
], ids=["unknown", "ok", "none"])
def test_queue_command_result_is_returned_verbatim_not_normalised(result):
    mgr = _Mgr(queue_result=result)

    out = _post(_client(mgr), _base(NODE, NCH, ms=40, request_id="rid"))

    assert out == result
    assert mgr.queue_calls == [{"serial": NODE, "ch": NCH, "cmd": "write", "value": 7,
                                "extra": {"ms": 40}, "request_id": "rid"}]
    assert mgr.driver_lookups == [(NODE, NCH)]


def test_unknown_channel_and_serial_returns_exact_not_found_error():
    mgr = _Mgr(sim=_SimRec(), nodes=(NODE,))

    out = _post(_client(mgr), {"serial": "GHOST", "channel": "cx", "cmd": "on"})

    assert out == {"ok": False, "status": "error",
                   "error": "không tìm thấy kênh cx của GHOST đang chạy trên edge này"}
    assert mgr.queue_calls == [] and mgr._drivers["SIM"].calls == []
    assert mgr.driver_lookups == [("GHOST", "cx")]
    assert _ring_fields() == [{"endpoint": "/api/command", "serial": "GHOST", "ch": "cx",
                               "cmd": "on"}]


def test_known_serial_but_other_channel_of_a_driver_serial_is_not_found():
    """PLC1 có driver cho c1 nhưng KHÔNG phải node: kênh khác -> không tìm thấy."""
    mgr = _Mgr(sim=_SimRec(), nodes=())

    out = _post(_client(mgr), {"serial": PLC, "channel": "other"})

    assert out["status"] == "error"
    assert out["error"] == "không tìm thấy kênh other của PLC1 đang chạy trên edge này"
    assert mgr._drivers["SIM"].calls == []


def test_driver_wins_when_both_driver_and_node_serial_match():
    sim = _SimRec(result={"ok": True, "status": "ok", "who": "driver"})
    mgr = _Mgr(sim=sim, nodes=(PLC,), queue_result={"who": "node"})

    out = _post(_client(mgr), _base(PLC, CH))

    assert out == {"ok": True, "status": "ok", "who": "driver"}
    assert sim.calls == [(CH, "write", 7)]
    assert mgr.queue_calls == []


def test_node_serial_with_unrouted_channel_uses_queue_even_if_serial_also_has_driver_channel():
    """Cùng serial PLC1: kênh c1 có driver (driver), kênh khác -> nhánh node."""
    sim = _SimRec()
    mgr = _Mgr(sim=sim, nodes=(PLC,), queue_result={"who": "node"})
    client = _client(mgr)

    out_driver = _post(client, _base(PLC, CH))
    out_node = _post(client, _base(PLC, "other"))

    assert out_driver == {"ok": True, "status": "ok"}
    assert out_node == {"who": "node"}
    assert sim.calls == [(CH, "write", 7)]
    assert [c["ch"] for c in mgr.queue_calls] == ["other"]


# ---------------------------------------------------------------------------
# (8) TimeoutError / exception
# ---------------------------------------------------------------------------

_UNKNOWN = {"ok": False, "status": "unknown",
            "error": "thiết bị không trả lời kịp - có thể đã thực thi"}


def _failing_world(path, exc):
    if path == "driver":
        mgr = _Mgr(sim=_SimRec(exc=exc), nodes=())
        return _client(mgr), mgr, PLC, CH
    mgr = _Mgr(queue_exc=exc)
    return _client(mgr), mgr, NODE, NCH


@pytest.mark.parametrize("path", ["driver", "node"])
@pytest.mark.parametrize("exc", [TimeoutError(), TimeoutError("modbus read timed out")],
                         ids=["bare", "with-message"])
def test_timeout_returns_unknown_status_without_leaking_message_and_logs_warning(
        path, exc, caplog):
    client, mgr, serial, ch = _failing_world(path, exc)

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _post(client, {"serial": serial, "channel": ch, "cmd": "zero"})

    assert out == _UNKNOWN
    warnings = _logs(caplog, logging.WARNING)
    assert len(warnings) == 1
    msg = warnings[0].getMessage()
    assert "zero" in msg and serial in msg and ch in msg
    assert _logs(caplog, logging.ERROR) == []
    assert len(inbound_api.recent_requests()) == 1


@pytest.mark.parametrize("path", ["driver", "node"])
@pytest.mark.parametrize("exc", [RuntimeError("modbus boom"), ValueError("hỏng"),
                                 ConnectionResetError("reset by peer"), KeyError("k"),
                                 RuntimeError()],
                         ids=["runtime", "value-vi", "oserror-not-timeout", "keyerror", "no-message"])
def test_other_exception_returns_error_str_exc_and_logs_error_with_traceback(
        path, exc, caplog):
    client, mgr, serial, ch = _failing_world(path, exc)

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _post(client, {"serial": serial, "channel": ch, "cmd": "tare"})

    assert out == {"ok": False, "status": "error", "error": str(exc)[:200]}
    errors = _logs(caplog, logging.ERROR)
    assert len(errors) == 1
    assert errors[0].exc_info is not None and errors[0].exc_info[1] is exc
    msg = errors[0].getMessage()
    assert "tare" in msg and serial in msg and ch in msg
    assert _logs(caplog, logging.WARNING) == []


@pytest.mark.parametrize("path", ["driver", "node"])
@pytest.mark.parametrize("n,expected_len", [(199, 199), (200, 200), (201, 200), (300, 200)])
def test_error_message_truncated_to_200_chars(path, n, expected_len):
    msg = "".join(chr(0x41 + (i % 26)) for i in range(n))
    client, mgr, serial, ch = _failing_world(path, RuntimeError(msg))

    out = _post(client, {"serial": serial, "channel": ch})

    assert out["status"] == "error" and out["ok"] is False
    assert len(out["error"]) == expected_len
    assert out["error"] == msg[:200]


def test_error_truncation_counts_characters_not_bytes():
    msg = "ệ" * 250
    client, mgr, serial, ch = _failing_world("node", RuntimeError(msg))

    out = _post(client, {"serial": serial, "channel": ch})

    assert out["error"] == "ệ" * 200


@pytest.mark.parametrize("which", ["driver_for_channel", "known_node_serials"])
def test_exception_in_manager_lookup_is_also_caught_as_error(which, caplog):
    exc = RuntimeError("lookup %s hỏng" % which)
    kw = {"lookup_exc": exc} if which == "driver_for_channel" else {"nodes_exc": exc}
    mgr = _Mgr(sim=_SimRec(), **kw)
    # known_node_serials chỉ được hỏi khi KHÔNG có driver -> dùng kênh không định tuyến.
    serial, ch = (PLC, CH) if which == "driver_for_channel" else ("GHOST", "cx")

    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        out = _post(_client(mgr), {"serial": serial, "channel": ch})

    assert out == {"ok": False, "status": "error", "error": str(exc)}
    assert len(_logs(caplog, logging.ERROR)) == 1


def test_timeout_in_manager_lookup_is_unknown_status():
    mgr = _Mgr(sim=_SimRec(), lookup_exc=TimeoutError())

    out = _post(_client(mgr), {"serial": PLC, "channel": CH})

    assert out == _UNKNOWN


# ---------------------------------------------------------------------------
# (9) _log_request đúng 1 lần cho request được chấp nhận
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("scenario", ["driver-ok", "node-ok", "not-found", "driver-timeout",
                                      "node-error", "driver-error"])
def test_log_request_recorded_exactly_once_per_accepted_request(scenario):
    if scenario == "driver-ok":
        mgr, serial, ch = _Mgr(sim=_SimRec()), PLC, CH
    elif scenario == "node-ok":
        mgr, serial, ch = _Mgr(), NODE, NCH
    elif scenario == "not-found":
        mgr, serial, ch = _Mgr(), "GHOST", "cx"
    elif scenario == "driver-timeout":
        mgr, serial, ch = _Mgr(sim=_SimRec(exc=TimeoutError())), PLC, CH
    elif scenario == "node-error":
        mgr, serial, ch = _Mgr(queue_exc=RuntimeError("x")), NODE, NCH
    else:
        mgr, serial, ch = _Mgr(sim=_SimRec(exc=RuntimeError("x"))), PLC, CH
    before = time.time()

    _post(_client(mgr), {"serial": serial, "channel": ch, "cmd": "blink", "value": 1})

    rows = inbound_api.recent_requests()
    assert len(rows) == 1
    assert rows[0]["ts"] >= before - 1 and rows[0]["ts"] <= time.time() + 1
    del rows[0]["ts"]
    assert rows == [{"endpoint": "/api/command", "serial": serial, "ch": ch, "cmd": "blink"}]


def test_two_accepted_requests_are_two_ring_rows_newest_first():
    mgr = _Mgr(sim=_SimRec())
    client = _client(mgr)

    _post(client, {"serial": PLC, "channel": CH, "cmd": "zero"})
    _post(client, {"serial": PLC, "channel": CH, "cmd": "tare"})

    assert [r["cmd"] for r in inbound_api.recent_requests()] == ["tare", "zero"]


def test_ring_records_the_effective_default_cmd_not_the_raw_body_value():
    mgr = _Mgr(sim=_SimRec())

    _post(_client(mgr), {"serial": PLC, "channel": CH, "cmd": None})

    assert _ring_fields()[0]["cmd"] == "read"


# ---------------------------------------------------------------------------
# (10) xác thực không đổi
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("kind", ["unsigned", "no-edge-code", "wrong-edge-code"])
def test_unauthenticated_request_is_401_rejected_before_any_command_handling(kind):
    sim = _SimRec()
    mgr = _Mgr(sim=sim)
    if kind == "unsigned":
        client = _client(mgr, signed=False)
    elif kind == "no-edge-code":
        client = _client(mgr, headers={})
    else:
        client = _client(mgr, headers={"X-Edge-Code": "WRONG-CODE"})
    # Body chứa cả lỗi validation: nếu auth chạy SAU, ta sẽ thấy ok:false/error 200.
    resp = client.post("/api/command", content=b"{not-json",
                       headers={"Content-Type": "application/json"})

    assert resp.status_code == 401
    detail = resp.json()["detail"]
    assert detail["ok"] is False and detail["status"] == "rejected"
    assert detail["error"].startswith("xác thực thất bại: ")
    assert mgr.untouched()
    assert inbound_api.recent_requests() == []
