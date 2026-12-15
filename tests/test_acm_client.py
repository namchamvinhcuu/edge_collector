# -*- coding: utf-8 -*-
"""Test edge_collector/acm_client.py + AcmUplink.start()/stop() (plan acm-edge-upgrade, bước 7a).

Hợp đồng đọc từ Odoo V2 (CHỈ ĐỌC): pcm_core/controllers/enroll.py (`register`/`status`/
`nodes`/`leave`, `_clean`, `_refuse`) và models/pcm_edge_enroll.py::_pcm_status_payload.
Mọi request đi qua httpx.MockTransport (AcmClient(transport=...)): không có mạng thật;
conftest._no_real_network làm test ĐỎ nếu lỡ chạm socket.

Trọng tâm: khóa edge không rò ra log/kết quả, đúng hình dạng wire, phân loại lỗi đúng
loại, và cổng URL fail-closed (không gửi gì khi URL rỗng/http/lạ)."""
import asyncio
import hashlib
import json
import logging
import socket

import httpx
import pytest

import edge_collector.acm_client as acm_client
import edge_collector.acm_identity as acm_identity
import edge_collector.acm_uplink as acm_uplink
from edge_collector.acm_client import (
    AcmClient, AcmResult, AcmStatus, BROWSER_USER_AGENT, KIND_CONFIG, KIND_FAILED, KIND_OK,
    KIND_REFUSED, KIND_TRANSIENT, KIND_UNKNOWN, MAX_NODES_PER_CALL, MAX_SERIALS)
from edge_collector.acm_identity import AcmIdentity
from edge_collector.acm_uplink import AcmUplink
from edge_collector.config import normalize_acm_url, settings
from edge_collector.store import Store

pytestmark = pytest.mark.anyio

KEY = "deadbeef" * 8
KEY_SHA = hashlib.sha256(KEY.encode()).hexdigest()
IDENTITY = AcmIdentity(KEY)
BASE = "https://odoo.test"
ROUTES = {"register": "/pcm/v2/edge/register", "status": "/pcm/v2/edge/status",
          "nodes": "/pcm/v2/edge/nodes", "leave": "/pcm/v2/edge/leave"}
METHODS = tuple(ROUTES)
LOGGERS = ("edge.acm_client", "edge.acm_identity", "edge.acm_uplink")

PENDING = {"status": "pending", "code": "", "name": "Line 1", "note": ""}
HUB = "wss://hub.example.test/hub/mqtt"
ACTIVE = {"status": "active", "code": "line_01", "name": "Line 1", "note": "",
          "mqtt": {"url": HUB}}


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    # conftest._restore_settings_singleton khôi phục settings sau mỗi test.
    settings.acm_url = BASE
    settings.acm_name = "Line 1 edge"
    settings.acm_contact = "ops@example.test"
    settings.edge_name = ""
    settings.edge_code = "EDGE-ABCD1234"          # dạng mặc định ngẫu nhiên: KHÔNG gửi code_hint
    # Không chạm mạng/đĩa thật khi dựng `machine`.
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "mid-123")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "192.168.1.5")
    monkeypatch.setattr(socket, "gethostname", lambda: "edge-host")


@pytest.fixture(autouse=True)
def _no_enrolment_loop(monkeypatch):
    """Các test `start()` ở file này kiểm tra định danh + client (bước 7a); vòng đăng ký (7b) có
    test riêng ở test_acm_enrol.py nên ở đây nó đứng yên - nếu không, start() sẽ tự gọi register."""
    async def idle(self):
        await self._stopping.wait()

    monkeypatch.setattr(AcmUplink, "_enrol_loop", idle)


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------
class Wire:
    """MockTransport handler: ghi lại request; `reply` là Response / Exception / callable."""

    def __init__(self, reply):
        self.reply = reply
        self.requests = []

    def __call__(self, request):
        self.requests.append(request)
        reply = self.reply(request) if callable(self.reply) else self.reply
        if isinstance(reply, BaseException):
            raise reply
        return reply

    def bodies(self):
        return [json.loads(r.content) for r in self.requests]


def make(reply):
    wire = Wire(reply)
    return AcmClient(transport=httpx.MockTransport(wire)), wire


def rpc(result, status=200):
    return httpx.Response(status, json={"jsonrpc": "2.0", "id": 1, "result": result})


def must_not_be_called(request):
    raise AssertionError("no request may be sent: %s" % request.url)


async def invoke(client, which):
    if which == "register":
        return await client.register(IDENTITY)
    if which == "status":
        return await client.status(IDENTITY)
    if which == "nodes":
        return await client.nodes(IDENTITY, ["S1"], [{"serial": "S1"}])
    return await client.leave(IDENTITY, "https://other.example/")


def all_strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for k, v in obj.items():
            yield from all_strings(k)
            yield from all_strings(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            yield from all_strings(v)


def log_blob(caplog):
    """Mọi thứ ghi vào log của 3 logger acm: message đã format, args, exc_text, traceback."""
    fmt = logging.Formatter()
    parts = []
    for r in caplog.records:
        if not r.name.startswith("edge.acm"):
            continue
        parts.append(r.getMessage())
        parts.append(repr(r.args))
        parts.append(str(r.exc_text))
        if r.exc_info:
            parts.append(fmt.formatException(r.exc_info))
    return "\n".join(parts)


def acm_records(caplog):
    return [r for r in caplog.records if r.name.startswith("edge.acm")]


@pytest.fixture
def acm_logs(caplog):
    for name in LOGGERS:
        caplog.set_level(logging.DEBUG, logger=name)
    return caplog


# ----------------------------------------------------------------------
# 3. Hình dạng request
# ----------------------------------------------------------------------
async def test_register_request_shape():
    client, wire = make(rpc(PENDING))

    result = await client.register(IDENTITY)

    assert result.kind == KIND_OK
    (req,) = wire.requests
    assert req.method == "POST"
    assert str(req.url) == BASE + "/pcm/v2/edge/register"
    assert req.headers["content-type"] == "application/json"
    body = json.loads(req.content)
    assert set(body) == {"jsonrpc", "method", "params", "id"}
    assert body["jsonrpc"] == "2.0" and body["method"] == "call"
    assert isinstance(body["id"], int) and not isinstance(body["id"], bool)
    # "code_hint" vắng: EDGE-ABCD1234 là mã ngẫu nhiên mặc định, Odoo không nhận làm gợi ý.
    assert body["params"] == {
        "key": KEY, "name": "Line 1 edge", "contact": "ops@example.test",
        "check_code": IDENTITY.check_code,
        "machine": {"hostname": "edge-host", "machine_id": "mid-123",
                    "lan_ip": "192.168.1.5", "version": acm_identity.EDGE_VERSION}}
    assert set(body["params"]["machine"]) == {"hostname", "machine_id", "lan_ip", "version"}


async def test_request_ids_increase_across_calls_and_routes():
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)
    await client.status(IDENTITY)
    await client.register(IDENTITY)

    ids = [b["id"] for b in wire.bodies()]
    assert all(isinstance(i, int) for i in ids)
    assert ids == sorted(set(ids)) and len(ids) == 3


async def test_register_check_code_in_request_is_the_one_odoo_computes():
    identity = AcmIdentity("1" * 64)
    client, wire = make(rpc(PENDING))

    await client.register(identity)

    assert wire.bodies()[0]["params"]["check_code"] == "279-470"        # vector Odoo/Go
    assert wire.bodies()[0]["params"]["key"] == "1" * 64


@pytest.mark.parametrize("code,sent", [
    ("edge_01", True), ("line_2b", True), ("a", True),
    ("EDGE-ABCD1234", False), ("", False), ("1abc", False), ("Edge_01", False),
    ("a" * 65, False), ("a-b", False)])
async def test_code_hint_only_when_odoo_accepts_the_code(code, sent):
    settings.edge_code = code
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    params = wire.bodies()[0]["params"]
    if sent:
        assert params["code_hint"] == code
    else:
        assert "code_hint" not in params


async def test_name_and_contact_are_read_at_call_time():
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)
    settings.acm_name = "Renamed edge"
    settings.acm_contact = "new@example.test"
    await client.register(IDENTITY)

    first, second = [b["params"] for b in wire.bodies()]
    assert (first["name"], first["contact"]) == ("Line 1 edge", "ops@example.test")
    assert (second["name"], second["contact"]) == ("Renamed edge", "new@example.test")


async def test_code_hint_is_read_at_call_time():
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)
    settings.edge_code = "edge_02"
    await client.register(IDENTITY)

    first, second = [b["params"] for b in wire.bodies()]
    assert "code_hint" not in first and second["code_hint"] == "edge_02"


@pytest.mark.parametrize("acm_name,edge_name,hostname,expected", [
    ("", "Plant edge", "edge-host", "Plant edge"),
    ("   ", "Plant edge", "edge-host", "Plant edge"),
    ("\x00\n", "Plant edge", "edge-host", "Plant edge"),       # chỉ còn ký tự không in được
    ("", "", "edge-host", "edge-host"),
    ("", "  ", "edge-host", "edge-host"),
    ("", "", "", "edge_collector"),
    ("Chosen", "Plant edge", "edge-host", "Chosen"),
])
async def test_register_name_fallback_chain(acm_name, edge_name, hostname, expected, monkeypatch):
    settings.acm_name, settings.edge_name = acm_name, edge_name
    monkeypatch.setattr(socket, "gethostname", lambda: hostname)
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    assert wire.bodies()[0]["params"]["name"] == expected


async def test_register_name_never_empty_for_odoo():
    """Odoo `_clean(name,64)` rỗng -> 'invalid name': tên gửi đi không bao giờ rỗng."""
    settings.acm_name = settings.edge_name = ""
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    assert wire.bodies()[0]["params"]["name"] != ""


async def test_register_truncates_name_and_contact_and_strips_nonprintable():
    settings.acm_name = "N" * 100
    settings.acm_contact = "c\x00o\nn​t" + "x" * 300
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    params = wire.bodies()[0]["params"]
    assert params["name"] == "N" * 64
    assert len(params["contact"]) == 128
    assert params["contact"].startswith("cont")
    for text in all_strings(params):
        assert text.isprintable(), repr(text)


async def test_register_sanitises_hostname_from_real_machine_info(monkeypatch):
    """Không vá machine_info: hostname bẩn đi qua machine_info() thật, vẫn gửi sạch."""
    monkeypatch.setattr(socket, "gethostname", lambda: "ho\x00st\n" + "h" * 400)
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    host = wire.bodies()[0]["params"]["machine"]["hostname"]
    assert host.isprintable() and host.startswith("host") and len(host) <= 253


async def test_status_request_shape():
    client, wire = make(rpc(PENDING))

    await client.status(IDENTITY)

    (req,) = wire.requests
    assert req.method == "POST"
    assert str(req.url) == BASE + "/pcm/v2/edge/status"
    assert req.headers["content-type"] == "application/json"
    body = json.loads(req.content)
    assert body["params"] == {"key": KEY}
    assert body["jsonrpc"] == "2.0" and body["method"] == "call"


async def test_nodes_request_shape():
    nodes = [{"serial": "N1", "name": "Node 1"}]
    client, wire = make(rpc({"ok": True, "result": {}, "missing": [], "meta": {}}))

    result = await client.nodes(IDENTITY, ["N1", "N2"], nodes)

    assert result.kind == KIND_OK
    (req,) = wire.requests
    assert req.method == "POST"
    assert str(req.url) == BASE + "/pcm/v2/edge/nodes"
    assert json.loads(req.content)["params"] == {
        "key": KEY, "serials": ["N1", "N2"], "nodes": nodes}


async def test_nodes_at_the_limits_is_sent():
    client, wire = make(rpc({"ok": True}))

    r = await client.nodes(IDENTITY, ["s%d" % i for i in range(MAX_SERIALS)],
                           [{"serial": "x"}] * MAX_NODES_PER_CALL)

    assert r.kind == KIND_OK and len(wire.requests) == 1
    assert (MAX_NODES_PER_CALL, MAX_SERIALS) == (50, 5000)


async def test_nodes_over_50_nodes_refused_without_any_request():
    client, wire = make(must_not_be_called)

    r = await client.nodes(IDENTITY, ["a"], [{"serial": "x"}] * (MAX_NODES_PER_CALL + 1))

    assert r.kind == KIND_REFUSED and wire.requests == []


async def test_nodes_over_5000_serials_refused_without_any_request():
    client, wire = make(must_not_be_called)

    r = await client.nodes(IDENTITY, ["s"] * (MAX_SERIALS + 1), [])

    assert r.kind == KIND_REFUSED and wire.requests == []


async def test_nodes_refusal_precedes_config_check():
    """Quá giới hạn -> refused kể cả khi URL hỏng (không cần cấu hình để biết payload sai)."""
    settings.acm_url = ""
    client, wire = make(must_not_be_called)

    r = await client.nodes(IDENTITY, [], [{}] * 51)

    assert r.kind == KIND_REFUSED and wire.requests == []


async def test_leave_request_shape():
    client, wire = make(rpc({"ok": True}))

    r = await client.leave(IDENTITY, "https://other.example/")

    assert r.kind == KIND_OK
    (req,) = wire.requests
    assert req.method == "POST"
    assert str(req.url) == BASE + "/pcm/v2/edge/leave"
    assert json.loads(req.content)["params"] == {"key": KEY, "to": "https://other.example/"}


async def test_leave_target_is_sanitised():
    client, wire = make(rpc({"ok": True}))

    await client.leave(IDENTITY, "https://o.example/\x00\n" + "p" * 500)

    to = wire.bodies()[0]["params"]["to"]
    assert to.isprintable() and to.startswith("https://o.example/p")
    assert len(to) <= 200


@pytest.mark.parametrize("which", METHODS)
async def test_every_route_goes_to_normalised_base_plus_route(which):
    client, wire = make(rpc({"ok": True, **PENDING}))

    await invoke(client, which)

    assert str(wire.requests[0].url) == BASE + ROUTES[which]


@pytest.mark.parametrize("which", METHODS)
async def test_user_agent_is_browser_like_not_httpx(which):
    client, wire = make(rpc({"ok": True, **PENDING}))

    await invoke(client, which)

    ua = wire.requests[0].headers["user-agent"]
    assert ua.startswith("Mozilla/5.0")
    assert "python-httpx" not in ua
    assert ua == BROWSER_USER_AGENT


# ----------------------------------------------------------------------
# 4. Phân loại response
# ----------------------------------------------------------------------
async def test_pending_result_is_ok_with_status():
    client, _ = make(rpc(PENDING))

    r = await client.register(IDENTITY)

    assert r.ok and r.kind == KIND_OK and r.status_code == 200
    assert r.status == AcmStatus(state="pending", code="", name="Line 1", note="", hub_url="")
    assert r.error == ""


async def test_active_result_keeps_code_and_wss_hub_url():
    client, _ = make(rpc(ACTIVE))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK
    assert r.status.state == "active"
    assert r.status.code == "line_01"
    assert r.status.hub_url == HUB


async def test_active_hub_url_is_normalised():
    client, _ = make(rpc(dict(ACTIVE, mqtt={"url": "WSS://hub.example.test:8443/hub/mqtt/"})))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK
    assert r.status.hub_url == "wss://hub.example.test:8443/hub/mqtt"


@pytest.mark.parametrize("state,code,note", [
    ("rejected", "", "Rejected by an engineer"),
    ("revoked", "line_01", "This edge was revoked in Odoo; its key no longer works."),
])
async def test_rejected_and_revoked_are_ok_without_hub_url(state, code, note):
    client, _ = make(rpc({"status": state, "code": code, "name": "Line 1", "note": note}))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK
    assert (r.status.state, r.status.code, r.status.note) == (state, code, note)
    assert r.status.hub_url == ""


async def test_non_active_with_garbage_code_drops_the_code():
    client, _ = make(rpc({"status": "rejected", "code": "BAD CODE!", "name": "n", "note": ""}))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK and r.status.code == ""


async def test_status_text_fields_are_bounded_and_printable():
    client, _ = make(rpc({"status": "pending", "code": "", "name": "n\x00ame",
                          "note": "z" * 1000}))

    r = await client.status(IDENTITY)

    assert r.status.name == "name"
    assert len(r.status.note) == 200


_BAD_HUBS = [
    {"url": "ws://hub-marker.example/hub/mqtt"},
    {"url": "http://hub-marker.example/hub/mqtt"},
    {"url": "https://hub-marker.example/hub/mqtt"},
    {"url": "mqtt://hub-marker.example/hub/mqtt"},
    {"url": "wss://user:hunter2@hub-marker.example/hub/mqtt"},
    {"url": "wss://hub-marker.example/hub/mqtt?token=hunter2"},
    {"url": "wss://hub-marker.example/hub/mqtt#frag"},
    {"url": "wss://hub-marker.example/hub /mqtt"},
    {"url": "wss://hub-marker.example/hub\n/mqtt"},
    {"url": "wss://hub-marker.example:0/hub/mqtt"},
    {"url": "wss:///hub/mqtt"},
    {"url": ""},
    {"url": None},
    {"url": 5},
    {"url": ["wss://hub-marker.example"]},
    {},
    None,
    "wss://hub-marker.example/hub/mqtt",      # mqtt không phải dict
    "MISSING",
]


@pytest.mark.parametrize("mqtt", _BAD_HUBS, ids=repr)
async def test_active_with_non_wss_hub_is_refused_and_url_is_not_logged(mqtt, acm_logs):
    payload = dict(ACTIVE)
    if mqtt == "MISSING":
        del payload["mqtt"]
    else:
        payload["mqtt"] = mqtt
    client, _ = make(rpc(payload))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_REFUSED
    assert r.error == "hub url not wss"
    assert r.status is None
    blob = log_blob(acm_logs) + repr(r)
    for secret in ("hub-marker", "hunter2", "user:", "token="):
        assert secret not in blob


async def test_register_with_ws_hub_never_logs_the_url(acm_logs):
    client, _ = make(rpc(dict(ACTIVE, mqtt={"url": "ws://plain-hub.example.test/hub/mqtt"})))

    r = await client.register(IDENTITY)

    assert r.kind == KIND_REFUSED
    assert acm_records(acm_logs), "một cảnh báo phải được ghi"
    assert "plain-hub.example.test" not in log_blob(acm_logs)
    assert "ws://" not in log_blob(acm_logs)


@pytest.mark.parametrize("code", ["", "BAD CODE", "1abc", "a" * 65, None, 5, "A-B"])
async def test_active_with_invalid_code_is_failed(code):
    client, _ = make(rpc(dict(ACTIVE, code=code)))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_FAILED and r.status is None


async def test_active_without_code_key_is_failed():
    payload = dict(ACTIVE)
    del payload["code"]
    client, _ = make(rpc(payload))

    assert (await client.status(IDENTITY)).kind == KIND_FAILED


@pytest.mark.parametrize("state", ["approved", "ACTIVE", "", None, 5, ["active"], "done"])
async def test_unknown_status_value_is_failed(state):
    client, _ = make(rpc(dict(PENDING, status=state)))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_FAILED and r.status is None


_REFUSALS = [
    ("unknown", KIND_UNKNOWN, "unknown"),
    ("too many requests, try again later", KIND_TRANSIENT, "too many requests, try again later"),
    ("busy", KIND_TRANSIENT, "busy"),
    ("invalid key", KIND_REFUSED, "invalid key"),
    ("check code does not match the key", KIND_REFUSED, "check code does not match the key"),
    ("invalid name", KIND_REFUSED, "invalid name"),
    ("invalid contact", KIND_REFUSED, "invalid contact"),
    ("not active", KIND_REFUSED, "not active"),
    ("invalid node list", KIND_REFUSED, "invalid node list"),
    ("invalid machine field: hostname", KIND_REFUSED, "invalid machine field"),
    ("invalid machine field: hostname, lan_ip", KIND_REFUSED, "invalid machine field"),
    ("invalid machine field", KIND_REFUSED, "invalid machine field"),
    ("invalid machine field: SENSITIVE-FIELD-NAME", KIND_REFUSED, "invalid machine field"),
    ("something new and odd SENSITIVE-RAW-TEXT", KIND_FAILED, "unrecognised"),
    ("Invalid Key", KIND_FAILED, "unrecognised"),
    ("unknown ", KIND_FAILED, "unrecognised"),
    ("Busy", KIND_FAILED, "unrecognised"),
    ("", KIND_FAILED, "unrecognised"),
    (None, KIND_FAILED, "unrecognised"),
    (5, KIND_FAILED, "unrecognised"),
    (["busy"], KIND_FAILED, "unrecognised"),
]


@pytest.mark.parametrize("which", METHODS)
@pytest.mark.parametrize("text,kind,error", _REFUSALS, ids=[repr(t[0]) for t in _REFUSALS])
async def test_ok_false_is_classified_by_the_fixed_table(which, text, kind, error, acm_logs):
    client, _ = make(rpc({"ok": False, "error": text}))

    r = await invoke(client, which)

    assert (r.kind, r.error) == (kind, error)
    assert r.status is None and r.data == {} and r.status_code == 200 and not r.ok
    blob = log_blob(acm_logs) + repr(r)
    assert "SENSITIVE" not in blob


async def test_ok_false_without_error_key_is_failed():
    client, _ = make(rpc({"ok": False}))

    r = await client.status(IDENTITY)

    assert (r.kind, r.error) == (KIND_FAILED, "unrecognised")


async def test_unrecognised_refusal_is_logged_without_the_raw_text(acm_logs):
    client, _ = make(rpc({"ok": False, "error": "Traceback RAW-ODOO-TEXT %s" % KEY}))

    r = await client.register(IDENTITY)

    assert r.kind == KIND_FAILED and r.error == "unrecognised"
    assert [x for x in acm_records(acm_logs) if x.levelno >= logging.WARNING]
    blob = log_blob(acm_logs) + repr(r)
    assert "RAW-ODOO-TEXT" not in blob and KEY not in blob


@pytest.mark.parametrize("which", METHODS)
async def test_jsonrpc_error_object_is_failed_and_traceback_never_leaks(which, acm_logs):
    error_reply = httpx.Response(200, json={
        "jsonrpc": "2.0", "id": 1,
        "error": {"code": 200, "message": "Odoo Server Error",
                  "data": {"name": "builtins.KeyError", "message": "MARKER-ODOO-MESSAGE",
                           "debug": "Traceback (most recent call last):\n  File x\n"
                                    "MARKER-ODOO-TRACEBACK key=%s" % KEY}}})
    client, _ = make(error_reply)

    r = await invoke(client, which)

    assert (r.kind, r.error) == (KIND_FAILED, "rpc error")
    blob = log_blob(acm_logs) + repr(r)
    assert "MARKER-ODOO" not in blob and KEY not in blob and "Traceback" not in blob


async def test_jsonrpc_error_wins_over_a_result_in_the_same_body():
    client, _ = make(httpx.Response(200, json={
        "error": {"message": "boom"}, "result": PENDING}))

    assert (await client.register(IDENTITY)).kind == KIND_FAILED


@pytest.mark.parametrize("code", [429, 500, 502, 503, 504, 599, 403])
@pytest.mark.parametrize("which", METHODS)
async def test_transient_http_codes(which, code, acm_logs):
    client, wire = make(httpx.Response(code, text="MARKER-BODY %s" % KEY))

    r = await invoke(client, which)

    assert (r.kind, r.error, r.status_code) == (KIND_TRANSIENT, "http %d" % code, code)
    assert len(wire.requests) == 1
    assert "MARKER-BODY" not in log_blob(acm_logs) and KEY not in log_blob(acm_logs)


@pytest.mark.parametrize("code", [404, 400, 401, 418, 405, 201, 204, 206])
@pytest.mark.parametrize("which", METHODS)
async def test_other_http_codes_are_failed(which, code):
    # Body hợp lệ như một câu trả lời thành công: chỉ HTTP status mới làm nó thành failed.
    client, _ = make(httpx.Response(code, json={"result": PENDING}))

    r = await invoke(client, which)

    assert (r.kind, r.error, r.status_code) == (KIND_FAILED, "http %d" % code, code)


@pytest.mark.parametrize("code", [301, 302, 303, 307, 308])
@pytest.mark.parametrize("which", METHODS)
async def test_redirects_are_not_followed_and_target_is_never_requested(which, code):
    def handler(request):
        if request.url.host == "odoo.test":
            return httpx.Response(code, json={"result": PENDING},
                                  headers={"Location": "http://evil.example/steal"})
        return rpc(PENDING)

    client, wire = make(handler)

    r = await invoke(client, which)

    assert r.kind == KIND_FAILED and r.status_code == code
    assert len(wire.requests) == 1
    assert all(req.url.host != "evil.example" for req in wire.requests)


@pytest.mark.parametrize("reply", [
    httpx.Response(200, text="<html>MARKER-HTML</html>"),
    httpx.Response(200, content=b""),
    httpx.Response(200, content=b"\xff\xfe\x00 not utf8"),
    httpx.Response(200, json=["list", "body"]),
    httpx.Response(200, json="a string"),
    httpx.Response(200, json=5),
    httpx.Response(200, json=None),
    httpx.Response(200, json={"jsonrpc": "2.0", "id": 1}),
    httpx.Response(200, json={"result": None}),
    httpx.Response(200, json={"result": "pending"}),
    httpx.Response(200, json={"result": ["pending"]}),
    httpx.Response(200, json={"result": 5}),
], ids=lambda r: repr(r.content[:30]))
@pytest.mark.parametrize("which", METHODS)
async def test_malformed_body_is_failed(which, reply, acm_logs):
    client, _ = make(reply)

    r = await invoke(client, which)

    assert r.kind == KIND_FAILED and r.status_code == 200
    assert r.status is None and r.data == {}
    assert "MARKER-HTML" not in log_blob(acm_logs)


@pytest.mark.parametrize("exc", [
    httpx.ConnectError("boom"), httpx.ReadTimeout("boom"), httpx.ConnectTimeout("boom"),
    httpx.RemoteProtocolError("boom"), httpx.WriteTimeout("boom"), httpx.PoolTimeout("boom"),
    httpx.ReadError("boom"), httpx.ProxyError("boom")], ids=lambda e: type(e).__name__)
@pytest.mark.parametrize("which", METHODS)
async def test_transport_errors_are_transient_without_exception_text(which, exc, acm_logs):
    exc = type(exc)("SENSITIVE-EXC-TEXT https://leak.example/?key=%s" % KEY)
    client, wire = make(exc)

    r = await invoke(client, which)

    assert r.kind == KIND_TRANSIENT
    assert r.error == "connection: %s" % type(exc).__name__
    assert r.status_code is None and len(wire.requests) == 1
    blob = log_blob(acm_logs) + repr(r)
    assert "SENSITIVE-EXC-TEXT" not in blob and KEY not in blob and "leak.example" not in blob


async def test_oserror_from_the_transport_is_transient():
    client, _ = make(OSError("SENSITIVE-OS-TEXT"))

    r = await client.status(IDENTITY)

    assert (r.kind, r.error) == (KIND_TRANSIENT, "connection: OSError")
    assert "SENSITIVE" not in repr(r)


async def test_nodes_ok_result_keeps_data():
    reply = {"ok": True, "result": {"created": 2, "updated": 1}, "missing": ["N9"], "meta": {}}
    client, _ = make(rpc(reply))

    r = await client.nodes(IDENTITY, ["N1"], [{"serial": "N1"}])

    assert r.kind == KIND_OK and r.data == reply and r.status is None


async def test_leave_ok_result_keeps_data():
    client, _ = make(rpc({"ok": True}))

    r = await client.leave(IDENTITY, "https://other.example")

    assert r.kind == KIND_OK and r.data == {"ok": True}


async def test_acm_status_repr_hides_note_and_hub_url():
    status = AcmStatus("active", "line_01", "n", "NOTE-TEXT", HUB)

    assert "hub.example" not in repr(status) and "NOTE-TEXT" not in repr(status)
    assert repr(AcmResult(KIND_OK)).startswith("AcmResult(")


# ----------------------------------------------------------------------
# 5. Fail-closed: cấu hình URL
# ----------------------------------------------------------------------
_BAD_URLS = ["", "   ", "http://odoo.test", "ftp://odoo.test", "wss://odoo.test",
             "https://user:pw@odoo.test", "https://user@odoo.test", "https://odoo.test/?a=1",
             "https://odoo.test/#frag", "https://odoo.test/a b", "https://odoo.test\\evil",
             "https://", "odoo.test", "https://odoo.test:0", "https://odoo.test:"]


@pytest.mark.parametrize("which", METHODS)
@pytest.mark.parametrize("url", _BAD_URLS, ids=repr)
async def test_bad_acm_url_is_config_and_sends_nothing(which, url, acm_logs):
    settings.acm_url = url
    client, wire = make(must_not_be_called)

    r = await invoke(client, which)

    assert r.kind == KIND_CONFIG and not r.ok
    assert wire.requests == []
    assert "pw" not in log_blob(acm_logs) and KEY not in log_blob(acm_logs)


@pytest.mark.parametrize("host_url", [
    "https://exa​mple.com",       # zero-width space
    "https://ｅxample.com",        # fullwidth Latin e
    "https://exa‎mple.com",       # left-to-right mark
    "https://exa­mple.com",       # soft hyphen
    "https://999.1.1.1",               # IPv4 không hợp lệ
])
@pytest.mark.parametrize("which", METHODS)
async def test_url_httpx_rejects_is_config_zero_requests_no_exception(which, host_url, acm_logs):
    # Tiền đề (đo trên httpx hiện tại): bộ chuẩn hóa chữ cho qua, httpx.URL thì ném InvalidURL.
    assert normalize_acm_url(host_url)
    with pytest.raises(httpx.InvalidURL):
        httpx.URL(normalize_acm_url(host_url) + "/pcm/v2/edge/register")
    settings.acm_url = host_url
    client, wire = make(must_not_be_called)

    r = await invoke(client, which)

    assert r.kind == KIND_CONFIG
    assert wire.requests == []
    assert host_url not in log_blob(acm_logs) and KEY not in log_blob(acm_logs)
    assert [x for x in acm_records(acm_logs) if x.levelno >= logging.WARNING]


async def test_invalid_url_guard_when_httpx_url_is_patched_to_raise(monkeypatch):
    """Phòng khi phiên bản httpx sau này chấp nhận mọi host trên: guard vẫn phải bắt."""
    def boom(*args, **kwargs):
        raise httpx.InvalidURL("nope")

    monkeypatch.setattr(acm_client.httpx, "URL", boom)
    client, wire = make(must_not_be_called)

    r = await client.register(IDENTITY)

    assert r.kind == KIND_CONFIG and wire.requests == []


async def test_url_is_renormalised_on_every_call_not_trusted_from_construction():
    client, wire = make(rpc(PENDING))
    assert (await client.status(IDENTITY)).kind == KIND_OK
    assert len(wire.requests) == 1

    settings.acm_url = "http://evil.example"             # sửa tay SAU khi dựng client
    r = await client.status(IDENTITY)

    assert r.kind == KIND_CONFIG
    assert len(wire.requests) == 1                       # không có request thứ hai
    settings.acm_url = "https://user:pw@odoo.test"
    assert (await client.register(IDENTITY)).kind == KIND_CONFIG
    settings.acm_url = ""
    assert (await client.leave(IDENTITY, "x")).kind == KIND_CONFIG
    assert len(wire.requests) == 1


async def test_hand_corrupted_url_set_before_first_call_is_still_refused():
    client, wire = make(must_not_be_called)
    settings.acm_url = "http://odoo.test"

    assert (await client.register(IDENTITY)).kind == KIND_CONFIG
    assert wire.requests == []


@pytest.mark.parametrize("raw,expected_base", [
    ("https://h.example/odoo/", "https://h.example/odoo"),
    ("https://h.example/odoo", "https://h.example/odoo"),
    ("https://h.example/", "https://h.example"),
    ("HTTPS://h.example:8443/a/b/", "https://h.example:8443/a/b"),
    ("  https://h.example  ", "https://h.example"),
])
async def test_path_prefix_and_trailing_slash_are_honoured(raw, expected_base):
    settings.acm_url = raw          # không qua /setup nên có thể chưa chuẩn hóa
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    assert str(wire.requests[0].url) == expected_base + "/pcm/v2/edge/register"


async def test_url_change_between_calls_is_followed():
    client, wire = make(rpc(PENDING))

    await client.status(IDENTITY)
    settings.acm_url = "https://other.test/odoo"
    await client.status(IDENTITY)

    assert [str(r.url) for r in wire.requests] == [
        BASE + "/pcm/v2/edge/status", "https://other.test/odoo/pcm/v2/edge/status"]


class _SpyClient(httpx.AsyncClient):
    created = []

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        _SpyClient.created.append(self)


@pytest.fixture
def spy_httpx(monkeypatch):
    _SpyClient.created = []
    monkeypatch.setattr(httpx, "AsyncClient", _SpyClient)
    return _SpyClient.created


async def test_constructor_never_raises_and_creates_no_httpx_client(spy_httpx):
    AcmClient()
    AcmClient(transport=httpx.MockTransport(must_not_be_called))

    assert spy_httpx == []


async def test_config_failure_creates_no_httpx_client(spy_httpx):
    settings.acm_url = ""
    client = AcmClient(transport=httpx.MockTransport(must_not_be_called))

    for which in METHODS:
        assert (await invoke(client, which)).kind == KIND_CONFIG

    assert spy_httpx == []


async def test_httpx_client_is_lazy_reused_and_closed_by_aclose(spy_httpx):
    client, wire = make(rpc(PENDING))
    assert spy_httpx == []

    await client.status(IDENTITY)
    await client.status(IDENTITY)

    assert len(spy_httpx) == 1 and not spy_httpx[0].is_closed
    await client.aclose()
    assert spy_httpx[0].is_closed


async def test_aclose_is_safe_before_first_use_and_twice(spy_httpx):
    client, _ = make(rpc(PENDING))

    await client.aclose()                    # trước lần dùng đầu
    await client.status(IDENTITY)
    await client.aclose()
    await client.aclose()                    # lần hai

    assert len(spy_httpx) == 1 and spy_httpx[0].is_closed


async def test_client_is_usable_again_after_aclose():
    client, wire = make(rpc(PENDING))
    await client.status(IDENTITY)
    await client.aclose()

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK and len(wire.requests) == 2


async def test_client_is_built_without_following_redirects_and_with_timeouts(spy_httpx):
    client, _ = make(rpc(PENDING))

    await client.status(IDENTITY)

    inner = spy_httpx[0]
    assert inner.follow_redirects is False
    assert inner.timeout.connect and inner.timeout.read


# ----------------------------------------------------------------------
# 6. Bí mật: quét toàn bộ log mọi nhánh
# ----------------------------------------------------------------------
def _leaky_replies():
    leak = "LEAKMARK %s %s" % (KEY, KEY_SHA)
    yield rpc(PENDING)
    yield rpc(ACTIVE)
    yield rpc(dict(ACTIVE, mqtt={"url": "ws://hub-marker.example/x?k=%s" % KEY}))
    yield rpc(dict(ACTIVE, mqtt={"url": "wss://u:%s@hub-marker.example/x" % KEY}))
    yield rpc(dict(ACTIVE, code="BAD " + leak))
    yield rpc(dict(PENDING, status="weird " + leak))
    yield rpc({"ok": False, "error": leak})
    yield rpc({"ok": False, "error": "invalid machine field: " + leak})
    yield rpc({"ok": False, "error": "unknown"})
    yield rpc({"ok": False, "error": "busy"})
    yield httpx.Response(200, json={"error": {"message": leak, "data": {"debug": leak}}})
    yield httpx.Response(200, text=leak)
    yield httpx.Response(200, json=[leak])
    yield httpx.Response(200, json={"result": leak})
    for code in (301, 403, 404, 429, 500):
        yield httpx.Response(code, text=leak, headers={"Location": "http://evil.example/" + KEY})
    yield httpx.ConnectError(leak)
    yield httpx.ReadTimeout(leak)
    yield OSError(leak)


@pytest.mark.parametrize("which", METHODS)
async def test_edge_key_never_appears_in_any_log_or_result(which, acm_logs):
    results = []
    for reply in _leaky_replies():
        client, _ = make(reply)
        results.append(await invoke(client, which))
    settings.acm_url = ""
    client, _ = make(must_not_be_called)
    results.append(await invoke(client, which))
    settings.acm_url = "https://exa​mple.com"
    client, _ = make(must_not_be_called)
    results.append(await invoke(client, which))

    assert acm_records(acm_logs)              # có log để mà quét
    # `data` (nodes/leave) là result thô của Odoo, giữ nguyên theo thiết kế - bản thân client
    # không log nó; phần còn lại của kết quả không được mang nội dung Odoo.
    blob = log_blob(acm_logs) + "\n".join(
        repr((r.kind, r.error, r.status_code, r.status)) for r in results)
    for secret in (KEY, KEY_SHA, KEY[:20], "LEAKMARK", "hub-marker", "evil.example",
                   "exa​mple"):
        assert secret not in blob, secret


async def test_successful_calls_log_nothing_sensitive(acm_logs):
    client, _ = make(rpc(ACTIVE))
    for which in METHODS:
        await invoke(client, which)

    blob = log_blob(acm_logs)
    assert KEY not in blob and KEY_SHA not in blob and HUB not in blob
    assert "hub.example.test" not in blob


# ----------------------------------------------------------------------
# AcmUplink.start()/stop() (7a: định danh + client, CHƯA gửi request)
# ----------------------------------------------------------------------
@pytest.fixture
def no_send(monkeypatch):
    """Mọi httpx.AsyncClient.send đều là lỗi (start() không được gửi gì)."""
    sent = []

    async def fail(self, request, *args, **kwargs):
        sent.append(str(request.url))
        raise AssertionError("request sent: %s" % request.url)

    monkeypatch.setattr(httpx.AsyncClient, "send", fail)
    return sent


async def test_default_settings_construct_start_stop_make_no_request(tmp_path, no_send,
                                                                     acm_logs):
    settings.uplink_profile = "pcm"
    settings.acm_url = ""
    store = Store(tmp_path / "d.db")
    up = AcmUplink(store)

    await up.start()
    assert up.identity is None and up.client is None
    assert up.status() == {"state": "disabled"}
    assert store.kv_get(acm_identity.KV_KEY) is None          # chưa sinh khóa khi chưa cấu hình
    await up.stop()
    await up.stop()

    client, wire = make(must_not_be_called)
    for which in METHODS:
        assert (await invoke(client, which)).kind == KIND_CONFIG
    bare = AcmClient()
    assert (await bare.register(IDENTITY)).kind == KIND_CONFIG
    await bare.aclose()
    assert wire.requests == [] and no_send == []


async def test_start_with_url_creates_identity_and_client_without_a_request(tmp_path, no_send,
                                                                            acm_logs,
                                                                            monkeypatch):
    monkeypatch.setattr(acm_identity.secrets, "token_hex", lambda n=None: KEY)
    settings.acm_url = BASE
    store = Store(tmp_path / "u.db")
    up = AcmUplink(store)

    await up.start()

    assert isinstance(up.identity, AcmIdentity) and up.identity.key == KEY
    assert isinstance(up.client, AcmClient)
    assert store.kv_get(acm_identity.KV_KEY) == KEY
    st = up.status()                                 # step 16a: the running status also carries counters
    assert (st["state"], st["enrol"]) == ("configured", "new")
    assert no_send == []
    blob = log_blob(acm_logs)
    assert up.identity.check_code in blob            # mã kiểm tra được phép hiển thị
    assert KEY not in blob and KEY_SHA not in blob
    await up.stop()


async def test_start_reuses_the_persisted_key(tmp_path, no_send):
    db = tmp_path / "r.db"
    first = AcmUplink(Store(db))
    await first.start()
    second = AcmUplink(Store(db))
    await second.start()

    assert first.identity.key == second.identity.key
    await first.stop()
    await second.stop()


@pytest.mark.parametrize("bad_url", [
    "https://exa​mple.com", "https://ｅxample.com", "https://999.1.1.1"])
async def test_start_with_httpx_invalid_url_never_raises_and_sends_nothing(
        tmp_path, no_send, bad_url, acm_logs):
    settings.acm_url = bad_url
    up = AcmUplink(Store(tmp_path / "i.db"))

    await up.start()

    assert no_send == []
    st = up.status()                                 # step 16a: the running status also carries counters
    assert (st["state"], st["enrol"]) == ("configured", "new")
    assert KEY not in log_blob(acm_logs) and bad_url not in log_blob(acm_logs)
    # Dù start() cho qua, client vẫn từ chối gửi khi dùng thật.
    wire_client, wire = make(must_not_be_called)
    assert (await wire_client.register(up.identity)).kind == KIND_CONFIG
    assert wire.requests == []
    await up.stop()


@pytest.mark.parametrize("bad_url", ["http://odoo.test", "https://u:p@odoo.test", ""])
async def test_start_with_bad_url_does_nothing(tmp_path, no_send, bad_url):
    settings.acm_url = bad_url
    store = Store(tmp_path / "b.db")
    up = AcmUplink(store)

    await up.start()

    assert up.identity is None and up.client is None
    assert store.kv_get(acm_identity.KV_KEY) is None
    assert no_send == []
    await up.stop()


async def test_start_survives_persistent_store_failure(tmp_path, monkeypatch, no_send, acm_logs):
    monkeypatch.setattr(acm_identity.secrets, "token_hex", lambda n=None: KEY)
    settings.acm_url = BASE
    store = Store(tmp_path / "f.db")

    def boom(key, value):
        raise OSError("disk full")

    monkeypatch.setattr(store, "kv_set", boom)
    up = AcmUplink(store)

    await up.start()                                  # KHÔNG ném

    assert up.status() == {"state": "error"}
    assert up.identity is None and up.client is None
    assert no_send == []
    errors = [r for r in acm_records(acm_logs) if r.levelno >= logging.ERROR]
    assert errors and errors[0].exc_info
    blob = log_blob(acm_logs)
    assert KEY not in blob and KEY_SHA not in blob
    await up.stop()                                    # stop() sau lỗi cũng an toàn


async def test_start_survives_failed_read_back(tmp_path, monkeypatch, no_send, acm_logs):
    monkeypatch.setattr(acm_identity.secrets, "token_hex", lambda n=None: KEY)
    settings.acm_url = BASE
    store = Store(tmp_path / "rb.db")
    monkeypatch.setattr(store, "kv_get", lambda key, default=None: None)
    up = AcmUplink(store)

    await up.start()

    assert up.status() == {"state": "error"}
    assert up.identity is None and up.client is None
    assert KEY not in log_blob(acm_logs)


async def test_stop_closes_the_underlying_httpx_client(tmp_path, monkeypatch, spy_httpx):
    handler = Wire(rpc(PENDING))
    monkeypatch.setattr(acm_uplink, "AcmClient",
                        lambda: AcmClient(transport=httpx.MockTransport(handler)))
    settings.acm_url = BASE
    up = AcmUplink(Store(tmp_path / "s.db"))
    await up.start()
    await up.client.status(up.identity)                # tạo httpx client lười
    assert len(spy_httpx) == 1 and not spy_httpx[0].is_closed

    await up.stop()

    assert spy_httpx[0].is_closed
    assert up.client is None
    await up.stop()                                    # lần hai vẫn ổn


async def test_stop_swallows_and_logs_aclose_failure(tmp_path, monkeypatch, acm_logs):
    settings.acm_url = BASE
    up = AcmUplink(Store(tmp_path / "x.db"))
    await up.start()

    async def boom():
        raise RuntimeError("close failed")

    monkeypatch.setattr(up.client, "aclose", boom)

    await up.stop()                                    # KHÔNG ném

    assert up.client is None
    assert [r for r in acm_records(acm_logs) if r.levelno >= logging.ERROR]


async def test_status_never_carries_key_url_or_error_text(tmp_path, no_send):
    settings.acm_url = BASE
    up = AcmUplink(Store(tmp_path / "st.db"))
    await up.start()

    blob = json.dumps(up.status())

    assert KEY not in blob and up.identity.key not in blob and "odoo.test" not in blob
    await up.stop()


# ----------------------------------------------------------------------
# Round 2 (review 7a)
# (A) _call không bao giờ ném: lỗi môi trường -> failed "internal: <Class>"
# ----------------------------------------------------------------------
async def test_bad_ssl_cert_file_env_is_failed_internal_not_an_exception(monkeypatch, acm_logs):
    """SSL_CERT_FILE trỏ file không có: httpx.AsyncClient() ném FileNotFoundError lúc dựng
    (lười, ở lần gọi đầu). Phải thành kết quả, bền vững qua các lần gọi, đường dẫn không lọt log."""
    monkeypatch.setenv("SSL_CERT_FILE", "/nonexistent/ca-SECRET-PATH.pem")
    client = AcmClient()                      # KHÔNG transport: đi qua dựng SSL context thật

    for which in METHODS * 2:                 # lần 2 vẫn lỗi vì _client còn None
        r = await invoke(client, which)
        assert (r.kind, r.error) == (KIND_FAILED, "internal: FileNotFoundError")
        assert r.retry_after_s == 0.0 and r.status_code is None
    blob = log_blob(acm_logs) + repr(r)
    assert "SECRET-PATH" not in blob and "nonexistent" not in blob and KEY not in blob
    assert any("FileNotFoundError" in x.getMessage() for x in acm_records(acm_logs))
    await client.aclose()                      # an toàn dù _client là None


@pytest.mark.parametrize("exc", [
    ImportError("socksio PROXY-SECRET-URL"), RuntimeError("boom PROXY-SECRET-URL"),
    KeyError("PROXY-SECRET-URL"), TypeError("PROXY-SECRET-URL"),     # ValueError = nhánh config
    AssertionError("PROXY-SECRET-URL"), RecursionError("PROXY-SECRET-URL"),
    LookupError("PROXY-SECRET-URL %s" % KEY)], ids=lambda e: type(e).__name__)
@pytest.mark.parametrize("which", METHODS)
async def test_unexpected_exception_while_building_client_is_failed_internal(
        which, exc, monkeypatch, acm_logs):
    def boom(*args, **kwargs):
        raise exc

    monkeypatch.setattr(httpx, "AsyncClient", boom)         # dựng client ném (vd socks5 thiếu socksio)
    client = AcmClient()

    r = await invoke(client, which)

    assert r.kind == KIND_FAILED
    assert r.error == "internal: %s" % type(exc).__name__
    blob = log_blob(acm_logs) + repr(r)
    assert "PROXY-SECRET-URL" not in blob and KEY not in blob
    assert type(exc).__name__ in log_blob(acm_logs)
    assert [x for x in acm_records(acm_logs) if x.levelno >= logging.WARNING]


@pytest.mark.parametrize("exc", [
    RuntimeError("x"), ValueError("x"), KeyError("x"), ImportError("x"), RecursionError("x"),
    UnicodeDecodeError("utf-8", b"\xff", 0, 1, "x"), ZeroDivisionError("x")],
    ids=lambda e: type(e).__name__)
async def test_non_httpx_exception_from_the_transport_is_failed_internal(exc, acm_logs):
    """Ngoài tuple (httpx.HTTPError, StreamError, OSError) đã bắt sẵn: thu hẹp lại catch ở
    wrapper sẽ làm các lỗi này lọt ra vòng đăng ký."""
    client, wire = make(exc)

    r = await client.status(IDENTITY)

    assert (r.kind, r.error) == (KIND_FAILED, "internal: %s" % type(exc).__name__)
    assert len(wire.requests) == 1


async def test_deeply_nested_json_body_is_failed_not_recursion_error(acm_logs):
    client, _ = make(httpx.Response(200, content=b"[" * 200000))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_FAILED
    assert r.error in ("internal: RecursionError", "not json")
    assert r.status is None and KEY not in log_blob(acm_logs)


async def test_cancelled_error_still_propagates():
    client, _ = make(asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await client.status(IDENTITY)


async def test_internal_error_log_has_only_the_class_name(acm_logs):
    client, _ = make(RuntimeError("INTERNAL-SECRET-TEXT /home/user/.ssl/key.pem " + KEY))

    r = await client.register(IDENTITY)

    msgs = [x.getMessage() for x in acm_records(acm_logs)]
    assert any("RuntimeError" in m for m in msgs)
    blob = log_blob(acm_logs) + repr(r)
    assert "INTERNAL-SECRET-TEXT" not in blob and ".ssl" not in blob and KEY not in blob
    assert all(x.exc_info is None for x in acm_records(acm_logs))     # không traceback


async def test_config_gate_still_precedes_the_internal_wrapper(monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("must not be reached")

    monkeypatch.setattr(httpx, "AsyncClient", boom)
    settings.acm_url = "http://odoo.test"

    r = await AcmClient().status(IDENTITY)

    assert r.kind == KIND_CONFIG


# ----------------------------------------------------------------------
# (B) retry_after_s: hợp đồng chính xác
# ----------------------------------------------------------------------
def test_retry_constants_and_defaults():
    assert acm_client.RATE_LIMIT_FLOOR_S == 600.0
    assert acm_client.RETRY_AFTER_MAX_S == 3600.0
    assert AcmResult(KIND_OK).retry_after_s == 0.0


_HTTP_DATE = "Wed, 21 Oct 2015 07:28:00 GMT"                 # quá khứ: dạng ngày bị bỏ qua
_FUTURE_HTTP_DATE = "Fri, 31 Dec 2100 23:59:59 GMT"           # tương lai: parse sẽ cho số lớn
_FLOOR_CODES = (429, 403)
_FLOORED = [          # (header, expected) cho 429 / 403: max(header, 600), header tối đa 3600
    (None, 600.0), ("0", 600.0), ("30", 600.0), ("599", 600.0), ("600", 600.0),
    ("900", 900.0), ("900.5", 900.5), ("3600", 3600.0), ("3601", 3600.0), ("7200", 3600.0),
    ("1e9", 3600.0), ("inf", 3600.0), ("1e400", 3600.0),
    (_HTTP_DATE, 600.0), (_FUTURE_HTTP_DATE, 600.0), ("soon", 600.0), ("", 600.0), ("nan", 600.0), ("-5", 600.0),
    ("-inf", 600.0), ("0x10", 600.0)]


@pytest.mark.parametrize("header,expected", _FLOORED, ids=repr)
@pytest.mark.parametrize("code", _FLOOR_CODES)
@pytest.mark.parametrize("which", METHODS)
async def test_429_and_403_wait_at_least_the_floor_and_at_most_the_cap(which, code, header,
                                                                      expected):
    headers = {} if header is None else {"Retry-After": header}
    client, _ = make(httpx.Response(code, headers=headers))

    r = await invoke(client, which)

    assert r.kind == KIND_TRANSIENT and r.status_code == code
    assert r.retry_after_s == expected
    assert isinstance(r.retry_after_s, float)


_5XX = [             # >= 500: giá trị header nếu có, KHÔNG có sàn; không có/xấu -> 0.0
    (None, 0.0), ("0", 0.0), ("30", 30.0), ("120", 120.0), ("599", 599.0), ("3600", 3600.0),
    ("7200", 3600.0), ("1e9", 3600.0), ("inf", 3600.0), ("2.5", 2.5),
    (_HTTP_DATE, 0.0), (_FUTURE_HTTP_DATE, 0.0), ("soon", 0.0), ("", 0.0), ("nan", 0.0), ("-1", 0.0), ("-inf", 0.0)]


@pytest.mark.parametrize("header,expected", _5XX, ids=repr)
@pytest.mark.parametrize("code", [500, 502, 503, 504, 599])
async def test_5xx_uses_the_retry_after_header_without_a_floor(code, header, expected):
    headers = {} if header is None else {"Retry-After": header}
    client, _ = make(httpx.Response(code, headers=headers))

    r = await client.register(IDENTITY)

    assert r.kind == KIND_TRANSIENT and r.status_code == code
    assert r.retry_after_s == expected
    assert isinstance(r.retry_after_s, float)


@pytest.mark.parametrize("which", METHODS)
@pytest.mark.parametrize("error", ["too many requests, try again later", "busy"])
async def test_odoo_rate_limit_and_busy_wait_exactly_the_floor(which, error):
    client, _ = make(rpc({"ok": False, "error": error}))

    r = await invoke(client, which)

    assert r.kind == KIND_TRANSIENT and r.error == error
    assert r.retry_after_s == 600.0


@pytest.mark.parametrize("code", [404, 400, 401, 418, 301, 302, 201, 204])
async def test_other_http_codes_have_no_retry_after_even_with_the_header(code):
    client, _ = make(httpx.Response(code, json={"result": PENDING},
                                    headers={"Retry-After": "900"}))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_FAILED and r.retry_after_s == 0.0


@pytest.mark.parametrize("which", METHODS)
@pytest.mark.parametrize("reply,kind", [
    (rpc({"ok": False, "error": "unknown"}), KIND_UNKNOWN),
    (rpc({"ok": False, "error": "invalid key"}), KIND_REFUSED),
    (rpc({"ok": False, "error": "invalid machine field: hostname"}), KIND_REFUSED),
    (rpc({"ok": False, "error": "not active"}), KIND_REFUSED),
    (rpc({"ok": False, "error": "weird new error"}), KIND_FAILED),
    (httpx.Response(200, json={"error": {"message": "x"}}), KIND_FAILED),
    (httpx.Response(200, text="not json"), KIND_FAILED),
    (httpx.Response(200, json={"result": 5}), KIND_FAILED),
    (httpx.ConnectError("x"), KIND_TRANSIENT),
    (httpx.ReadTimeout("x"), KIND_TRANSIENT),
    (OSError("x"), KIND_TRANSIENT),
    (RuntimeError("x"), KIND_FAILED),
], ids=lambda v: v if isinstance(v, str) else type(v).__name__)
async def test_everything_else_has_zero_retry_after(which, reply, kind):
    client, _ = make(reply)

    r = await invoke(client, which)

    assert r.kind == kind and r.retry_after_s == 0.0


async def test_ok_and_config_have_zero_retry_after():
    client, _ = make(rpc(ACTIVE))
    assert (await client.status(IDENTITY)).retry_after_s == 0.0
    ok_nodes, _ = make(rpc({"ok": True}))
    assert (await ok_nodes.nodes(IDENTITY, [], [])).retry_after_s == 0.0
    settings.acm_url = ""
    assert (await client.status(IDENTITY)).retry_after_s == 0.0
    r = await client.nodes(IDENTITY, ["s"] * (MAX_SERIALS + 1), [])
    assert r.kind == KIND_REFUSED and r.retry_after_s == 0.0


async def test_hub_url_refusal_has_zero_retry_after():
    client, _ = make(rpc(dict(ACTIVE, mqtt={"url": "ws://h/x"})))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_REFUSED and r.retry_after_s == 0.0


async def test_retry_after_header_is_read_per_response_not_cached():
    replies = iter([httpx.Response(503, headers={"Retry-After": "120"}),
                    httpx.Response(503), httpx.Response(429)])
    client, _ = make(lambda request: next(replies))

    waits = [(await client.status(IDENTITY)).retry_after_s for _ in range(3)]

    assert waits == [120.0, 0.0, 600.0]


def test_acm_result_repr_hides_data_but_keeps_the_diagnostic_fields():
    r = AcmResult(KIND_OK, error="", status_code=200, data={"payload": "DATA-SECRET-MARKER"})

    text = repr(r)

    assert "DATA-SECRET-MARKER" not in text and "payload" not in text
    assert "kind='ok'" in text and "status_code=200" in text and "retry_after_s" in text
    assert r.data == {"payload": "DATA-SECRET-MARKER"}      # vẫn đọc được qua thuộc tính


async def test_nodes_result_repr_does_not_include_the_odoo_result(acm_logs):
    client, _ = make(rpc({"ok": True, "result": {"n": "ODOO-RESULT-MARKER " + KEY}}))

    r = await client.nodes(IDENTITY, ["N1"], [])

    assert r.kind == KIND_OK and "ODOO-RESULT-MARKER" in json.dumps(r.data)
    assert "ODOO-RESULT-MARKER" not in repr(r) and KEY not in repr(r)
    assert "ODOO-RESULT-MARKER" not in str(r) and "ODOO-RESULT-MARKER" not in "%s %r" % (r, r)


# ----------------------------------------------------------------------
# (C) `\Z`: "\n" cuối không còn lọt qua
# ----------------------------------------------------------------------
@pytest.mark.parametrize("code", ["abc\n", "line_01\n", "abc\n\n", "abc\r\n"], ids=repr)
async def test_active_code_with_trailing_newline_is_failed(code):
    client, _ = make(rpc(dict(ACTIVE, code=code)))

    r = await client.status(IDENTITY)

    assert (r.kind, r.error) == (KIND_FAILED, "active without a valid code")
    assert r.status is None


async def test_non_active_code_with_trailing_newline_is_dropped():
    client, _ = make(rpc({"status": "revoked", "code": "line_01\n", "name": "n", "note": ""}))

    r = await client.status(IDENTITY)

    assert r.kind == KIND_OK and r.status.code == ""


async def test_active_code_without_newline_is_still_accepted():
    client, _ = make(rpc(dict(ACTIVE, code="line_01")))

    assert (await client.status(IDENTITY)).status.code == "line_01"


async def test_edge_code_with_trailing_newline_sends_no_code_hint():
    settings.edge_code = "edge_01\n"
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    assert "code_hint" not in wire.bodies()[0]["params"]


# ----------------------------------------------------------------------
# (D) tên fallback theo hostname được sanitize + cắt 64
# ----------------------------------------------------------------------
async def test_register_name_from_a_long_hostname_is_cut_to_64(monkeypatch):
    settings.acm_name = settings.edge_name = ""
    monkeypatch.setattr(socket, "gethostname", lambda: "h" * 100)
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    params = wire.bodies()[0]["params"]
    assert params["name"] == "h" * 64
    assert params["machine"]["hostname"] == "h" * 100          # machine giữ hostname đầy đủ (<= 253)


async def test_register_name_from_a_dirty_hostname_is_printable(monkeypatch):
    settings.acm_name = settings.edge_name = ""
    monkeypatch.setattr(socket, "gethostname", lambda: "ho\x00st\n" + "n" * 100)
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    name = wire.bodies()[0]["params"]["name"]
    assert name.startswith("hostn") and len(name) == 64 and name.isprintable()
    assert "\x00" not in name and "\n" not in name


async def test_register_name_sanitises_an_unsanitised_machine_hostname(monkeypatch):
    """machine_info() thay bằng bản KHÔNG sanitize: bước tên tự thân phải sạch (<= 64, in được)."""
    settings.acm_name = settings.edge_name = ""
    machine = {"hostname": "a\x07b" + "z" * 200, "machine_id": "m", "lan_ip": "", "version": "1"}
    monkeypatch.setattr(acm_client, "machine_info", lambda: dict(machine))
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    name = wire.bodies()[0]["params"]["name"]
    assert name.startswith("abzzz") and len(name) == 64 and name.isprintable()


async def test_register_name_falls_to_default_when_hostname_has_nothing_printable(monkeypatch):
    settings.acm_name = settings.edge_name = ""
    monkeypatch.setattr(socket, "gethostname", lambda: "\x00\x01  \n")
    client, wire = make(rpc(PENDING))

    await client.register(IDENTITY)

    assert wire.bodies()[0]["params"]["name"] == "edge_collector"


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), object(), {1, 2}])
async def test_unserializable_payload_is_refused_without_any_request(bad):
    """allow_nan=False: NaN/Infinity (hoặc kiểu không phải JSON) KHÔNG được gửi sang Odoo dưới
    dạng JSON sai - kind refused "payload not serializable", không có request nào."""
    client, wire = make(must_not_be_called)

    result = await client.nodes(IDENTITY, ["S1"], [{"serial": "S1", "meta": {"x": bad}}])

    assert result.kind == KIND_REFUSED and result.error == "payload not serializable"
    assert wire.requests == []
    await client.aclose()
