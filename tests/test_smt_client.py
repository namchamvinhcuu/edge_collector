# -*- coding: utf-8 -*-
"""Test edge_collector/smt_client.py - client HTTP ký HMAC gọi /smt/api/v1/*
của coasia_smt_ingest (task smt-uplink-p1, hợp đồng chốt 2026-10-26 với
session coasia-odoo).

KHÔNG gọi mạng thật: thay SmtClient._client bằng httpx.AsyncClient dùng
httpx.MockTransport. Chữ ký được tính lại ĐỘC LẬP trong test (không gọi
smt_client.string_to_sign) theo đúng chuỗi trong hợp đồng, để test bắt được
nếu phía edge lệch hợp đồng; thêm 1 test đối chiếu với
inbound_api._downlink_string_to_sign (chiều Odoo -> edge) - hai chiều phải
dùng CÙNG một định dạng."""
import hashlib
import hmac
import math
import types

import httpx
import pytest
from starlette.requests import Request

import edge_collector.inbound_api as inbound_api
import edge_collector.smt_client as smt_client
from edge_collector.config import settings
from edge_collector.smt_client import SmtClient, string_to_sign

pytestmark = pytest.mark.anyio

SMT_KEY = "test-smt-key-0123456789"  # secret-allow: test fixture, không phải credential thật
EVENTS_PATH = "/smt/api/v1/events"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _smt_settings():
    # conftest._restore_settings_singleton khôi phục settings sau mỗi test.
    settings.main_url = "https://odoo.test"
    settings.smt_key = SMT_KEY
    settings.smt_allow_http = False
    settings.edge_code = "EDGE-SMT-T"


def _expected_sig(key, method, path, ts, nonce, body):
    msg = "%s\n%s\n%s\n%s\n%s" % (method, path, ts, nonce, hashlib.sha256(body).hexdigest())
    return hmac.new(key.encode(), msg.encode(), hashlib.sha256).hexdigest()


async def _client_with(handler):
    c = SmtClient()
    await c._client.aclose()
    c._client = httpx.AsyncClient(base_url=settings.main_url,
                                  transport=httpx.MockTransport(handler))
    return c


def _fake_time(monkeypatch, *values):
    """Thay `time` CHỈ trong module smt_client: time.time() trả lần lượt các
    giá trị cho trước (giá trị cuối lặp lại)."""
    seq = list(values)

    def fake():
        return seq.pop(0) if len(seq) > 1 else seq[0]

    monkeypatch.setattr(smt_client, "time", types.SimpleNamespace(time=fake))


# ----------------------------------------------------------------------
# Ký request
# ----------------------------------------------------------------------

async def test_post_signs_request_with_canonical_contract_string():
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, json={"ok": True, "results": []})

    c = await _client_with(handler)
    body = b'{"edge_code":"EDGE-SMT-T","events":[]}'

    res = await c.post(EVENTS_PATH, body)

    assert res["ok"] is True and res["status_code"] == 200
    assert len(seen) == 1
    req = seen[0]
    h = req.headers
    assert req.method == "POST"
    assert req.url.path == EVENTS_PATH
    assert req.url.query == b""                       # không bao giờ có query string
    assert req.content == body                         # gửi đúng bytes đã ký
    assert h["content-type"] == "application/json"
    assert h["x-edge-code"] == "EDGE-SMT-T"
    assert h["x-edge-ts"].isdigit()
    assert len(h["x-edge-nonce"]) == 32 and int(h["x-edge-nonce"], 16) >= 0
    assert h["x-edge-sig"] == _expected_sig(SMT_KEY, "POST", EVENTS_PATH, h["x-edge-ts"],
                                            h["x-edge-nonce"], body)
    await c.aclose()


async def test_post_signs_logical_route_not_base_url_prefix_regression_r2():
    """Regression (review smt-uplink-p1 vòng 2): EDGE_MAIN_URL có prefix
    (https://h/odoo) -> request đi tới /odoo/smt/api/v1/events nhưng proxy bỏ
    prefix trước khi tới Odoo, Odoo kiểm chữ ký trên /smt/api/v1/events. Ký
    request.url.path (có prefix) = 401 vĩnh viễn."""
    settings.main_url = "https://h/odoo"
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, json={"ok": True})

    c = await _client_with(handler)
    body = b'{"events":[]}'

    await c.post(EVENTS_PATH, body)

    req = seen[0]
    h = req.headers
    assert req.url.path == "/odoo" + EVENTS_PATH
    assert h["x-edge-sig"] == _expected_sig(SMT_KEY, "POST", EVENTS_PATH, h["x-edge-ts"],
                                            h["x-edge-nonce"], body)
    assert h["x-edge-sig"] != _expected_sig(SMT_KEY, "POST", "/odoo" + EVENTS_PATH,
                                            h["x-edge-ts"], h["x-edge-nonce"], body)
    await c.aclose()


async def test_post_signs_with_hot_reloaded_key_on_next_request():
    """EDGE_SMT_KEY hot-reload (/setup -> settings.reload() sửa tại chỗ): request
    SAU khi đổi khóa phải ký bằng khóa MỚI và không còn khớp khóa cũ - client
    không được giữ bản sao khóa lúc khởi tạo."""
    new_key = "rotated-smt-key-9876"  # secret-allow: test fixture
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, json={"ok": True})

    c = await _client_with(handler)
    body = b'{"x":1}'

    await c.post(EVENTS_PATH, body)
    settings.smt_key = new_key
    await c.post(EVENTS_PATH, body)

    def verifies(req, key):
        h = req.headers
        return h["x-edge-sig"] == _expected_sig(key, "POST", EVENTS_PATH, h["x-edge-ts"],
                                                h["x-edge-nonce"], body)

    first, second = seen
    assert verifies(first, SMT_KEY) and not verifies(first, new_key)
    assert verifies(second, new_key) and not verifies(second, SMT_KEY)
    await c.aclose()


async def test_post_uses_fresh_nonce_per_request():
    seen = []

    def handler(request):
        seen.append(request.headers["x-edge-nonce"])
        return httpx.Response(200, json={"ok": True})

    c = await _client_with(handler)
    await c.post(EVENTS_PATH, b"{}")
    await c.post(EVENTS_PATH, b"{}")

    assert len(set(seen)) == 2
    await c.aclose()


@pytest.mark.parametrize("path", [EVENTS_PATH, "/smt/api/v1/config", "/smt/api/v1/heartbeat"])
def test_string_to_sign_identical_to_downlink_verifier_format(path):
    """Hai chiều dùng CÙNG một chuỗi ký (hợp đồng mục 1): chuỗi edge ký khi gửi
    lên phải giống hệt chuỗi inbound_api._downlink_string_to_sign dựng cho
    cùng method/path/ts/nonce/body (request không có query)."""
    body = b'{"a":1,"b":"\xc3\xa2"}'
    request = Request({"type": "http", "method": "POST", "path": path,
                       "query_string": b"", "headers": []})

    ours = string_to_sign("post", path, "1790000000", "abc123", body)

    assert ours == inbound_api._downlink_string_to_sign(request, "1790000000", "abc123", body)
    assert ours == ("POST\n%s\n1790000000\nabc123\n%s" % (
        path, hashlib.sha256(body).hexdigest())).encode()


async def test_post_ts_header_is_int_of_now_plus_clock_offset(monkeypatch):
    seen = []

    def handler(request):
        seen.append(request.headers["x-edge-ts"])
        return httpx.Response(200, json={"ok": True})

    c = await _client_with(handler)
    _fake_time(monkeypatch, 1_000_000.7)
    c.clock_offset_s = 42.5

    await c.post(EVENTS_PATH, b"{}")

    assert seen == ["1000043"]          # int(1_000_000.7 + 42.5) = 1_000_043
    assert c.now() == pytest.approx(1_000_000.7 + c.clock_offset_s)
    await c.aclose()


async def test_post_json_serialises_once_and_rejects_non_finite_numbers():
    seen = []

    def handler(request):
        seen.append(request.content)
        return httpx.Response(200, json={"ok": True})

    c = await _client_with(handler)

    await c.post_json("/smt/api/v1/heartbeat", {"a": 1})
    with pytest.raises(ValueError):
        await c.post_json("/smt/api/v1/heartbeat", {"a": math.nan})

    assert seen == [b'{"a": 1}']        # request NaN không được gửi đi
    await c.aclose()


# ----------------------------------------------------------------------
# config_error - không gửi khi thiếu khóa / URL http
# ----------------------------------------------------------------------

async def test_post_without_key_sends_nothing():
    seen = []
    settings.smt_key = ""
    c = await _client_with(lambda r: seen.append(r) or httpx.Response(200, json={"ok": True}))

    res = await c.post(EVENTS_PATH, b"{}")

    assert seen == []
    assert res["ok"] is False and res["status_code"] is None
    assert "EDGE_SMT_KEY" in res["error"]
    assert SmtClient.config_error() == res["error"]
    await c.aclose()


async def test_post_refuses_plain_http_url_unless_allowed():
    seen = []
    settings.main_url = "http://odoo.test"
    c = await _client_with(lambda r: seen.append(r) or httpx.Response(200, json={"ok": True}))

    refused = await c.post(EVENTS_PATH, b"{}")
    settings.smt_allow_http = True
    allowed = await c.post(EVENTS_PATH, b"{}")

    assert refused["ok"] is False and refused["status_code"] is None
    assert "https://" in refused["error"]
    assert allowed["ok"] is True and allowed["status_code"] == 200
    assert len(seen) == 1
    await c.aclose()


def test_config_error_none_for_https_with_key():
    assert SmtClient.config_error() is None


def test_config_error_rejects_https_lookalike_prefix():
    settings.main_url = "httpsx://odoo.test"
    assert SmtClient.config_error() is not None


def test_refresh_base_url_follows_settings():
    c = SmtClient()
    settings.main_url = "https://new-odoo.test"

    c.refresh_base_url()

    assert str(c._client.base_url).startswith("https://new-odoo.test")


# ----------------------------------------------------------------------
# Đồng hồ: server_time_ms (ms, điểm giữa) rồi mới tới header Date
# ----------------------------------------------------------------------

async def test_clock_offset_from_body_server_time_ms_uses_midpoint(monkeypatch):
    # time.time(): now() khi ký = 1000, t0 = 1000, t1 = 1002 -> điểm giữa 1001
    _fake_time(monkeypatch, 1000.0, 1000.0, 1002.0)
    c = await _client_with(lambda r: httpx.Response(
        200, json={"ok": True, "server_time_ms": 1_011_250},
        headers={"Date": "Thu, 01 Jan 1970 00:20:00 GMT"}))

    await c.post(EVENTS_PATH, b"{}")

    assert c.clock_offset_s == pytest.approx(1011.25 - 1001.0)   # body thắng header Date
    await c.aclose()


async def test_clock_offset_falls_back_to_date_header(monkeypatch):
    _fake_time(monkeypatch, 1000.0, 1000.0, 1002.0)
    c = await _client_with(lambda r: httpx.Response(
        200, json={"ok": True}, headers={"Date": "Thu, 01 Jan 1970 00:20:00 GMT"}))

    await c.post(EVENTS_PATH, b"{}")

    assert c.clock_offset_s == pytest.approx(1200.0 - 1001.0)
    await c.aclose()


async def test_clock_offset_updated_from_error_response(monkeypatch):
    """Hợp đồng mục 5: server_time_ms có trên MỌI phản hồi, kể cả 401 - edge
    phải chỉnh giờ từ cả phản hồi lỗi (đó là đường thoát của clock_skew)."""
    _fake_time(monkeypatch, 1000.0, 1000.0, 1000.0)
    c = await _client_with(lambda r: httpx.Response(
        401, json={"ok": False, "error_code": "clock_skew", "server_time_ms": 1_090_000}))

    res = await c.post(EVENTS_PATH, b"{}")

    assert res["status_code"] == 401 and res["error_code"] == "clock_skew"
    assert c.clock_offset_s == pytest.approx(90.0)
    await c.aclose()


@pytest.mark.parametrize("bogus", [True, "1011250", 0, -5])
async def test_clock_offset_ignores_non_int_server_time_ms(monkeypatch, bogus):
    _fake_time(monkeypatch, 1000.0, 1000.0, 1002.0)
    c = await _client_with(lambda r: httpx.Response(
        200, json={"ok": True, "server_time_ms": bogus},
        headers={"Date": "Thu, 01 Jan 1970 00:20:00 GMT"}))

    await c.post(EVENTS_PATH, b"{}")

    assert c.clock_offset_s == pytest.approx(199.0)   # dùng header Date, bỏ qua body
    await c.aclose()


async def test_clock_offset_unchanged_without_any_server_clock(monkeypatch):
    _fake_time(monkeypatch, 1000.0, 1000.0, 1002.0)
    c = await _client_with(lambda r: httpx.Response(
        200, json={"ok": True, "server_time_ms": True}))
    c.clock_offset_s = 7.0

    await c.post(EVENTS_PATH, b"{}")

    assert c.clock_offset_s == 7.0
    await c.aclose()


# ----------------------------------------------------------------------
# Lỗi mạng / body lạ - không raise, luôn trả dict có ok + status_code
# ----------------------------------------------------------------------

async def test_post_network_error_returns_dict_without_raising():
    def handler(request):
        raise httpx.ConnectError("boom", request=request)

    c = await _client_with(handler)

    res = await c.post(EVENTS_PATH, b"{}")

    assert res["ok"] is False and res["status_code"] is None
    await c.aclose()


@pytest.mark.parametrize("response", [
    httpx.Response(502, text="<html>Bad gateway</html>"),
    httpx.Response(500, json=["not", "an", "object"]),
])
async def test_post_non_object_error_body_is_failure_dict(response):
    c = await _client_with(lambda r: response)

    res = await c.post(EVENTS_PATH, b"{}")

    assert res["ok"] is False
    assert res["status_code"] == response.status_code
    await c.aclose()


async def test_post_parses_retry_after_header_on_429():
    c = await _client_with(lambda r: httpx.Response(
        429, json={"ok": False, "retry_after": 3}, headers={"Retry-After": "17"}))

    res = await c.post(EVENTS_PATH, b"{}")

    assert res["status_code"] == 429 and res["retry_after"] == 17
    await c.aclose()
