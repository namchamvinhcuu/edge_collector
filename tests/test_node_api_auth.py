# -*- coding: utf-8 -*-
"""Test xác thực X-API-Key của node_api (plan acm-edge-upgrade, bước 1).

`_key_matches` so khóa bằng hmac.compare_digest trên BYTES: header không-ASCII
phải bị từ chối bằng JSON reject bình thường (ok: False), KHÔNG được thành
HTTP 500 (compare_digest(str, str) ném TypeError với ký tự không-ASCII).

App tối giản chỉ mount router node_api + manager giả (cùng kiểu
test_ops_api.py), không đụng agent/store thật."""
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.node_api as node_api

SERIAL = "NODE1"
KEY = "k" * 32  # secret-allow: test fixture, không phải credential thật
NON_ASCII_KEY = "é" * 32


class _FakeManager:
    def __init__(self, keys):
        self._keys = keys
        self.touched = []

    def cached_node_api_key(self, serial):
        return self._keys.get(serial)

    def touch_node(self, serial):
        self.touched.append(serial)

    def node_pull_command(self, serial):
        return None


class _FakeAgent:
    def __init__(self):
        self.readings = []

    def push_node_reading(self, serial, ch, v, s, q, ts, stable):
        self.readings.append((serial, ch, v))


def _make(keys):
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = _FakeManager(keys)
    app.state.agent = _FakeAgent()
    # raise_server_exceptions=False: một HTTP 500 thật hiện ra là status 500
    # (không bị TestClient ném lại thành exception) -> assert rõ ràng.
    return TestClient(app, raise_server_exceptions=False), app


@pytest.fixture()
def keyed():
    return _make({SERIAL: KEY})


def _hdr(serial=SERIAL, key=None):
    h = {"X-Device-Serial": serial}
    if key is not None:
        h["X-API-Key"] = key
    return h


def _raw_hdr(key_bytes, serial=SERIAL):
    """Header với byte thô (httpx gửi nguyên bytes; starlette decode latin-1)."""
    return {b"X-Device-Serial": serial.encode(), b"X-API-Key": key_bytes}


_BODY = {"items": [{"ch": "temp", "v": 1.5}]}


# --- data route (_auth): /node/v1/measurements ---------------------------


def test_data_route_right_key_is_accepted(keyed):
    client, app = keyed

    resp = client.post("/node/v1/measurements", json=_BODY, headers=_hdr(key=KEY))

    assert resp.status_code == 200
    assert resp.json() == {"ok": True, "accepted": 1}
    assert app.state.agent.readings == [(SERIAL, "temp", 1.5)]


def test_data_route_wrong_key_is_rejected(keyed):
    client, app = keyed

    resp = client.post("/node/v1/measurements", json=_BODY, headers=_hdr(key="x" * 32))

    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert app.state.agent.readings == []


def test_data_route_missing_key_is_rejected_when_edge_holds_a_key(keyed):
    client, app = keyed

    resp = client.post("/node/v1/measurements", json=_BODY, headers=_hdr())

    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert app.state.agent.readings == []


@pytest.mark.parametrize("raw", [
    NON_ASCII_KEY.encode("latin-1"),   # byte 0xE9 * 32 (header latin-1)
    NON_ASCII_KEY.encode("utf-8"),     # byte 0xC3 0xA9 * 32 (UTF-8 thô)
], ids=["latin1", "utf8"])
def test_data_route_non_ascii_key_is_rejected_not_500(keyed, raw):
    client, app = keyed

    resp = client.post("/node/v1/measurements", json=_BODY, headers=_raw_hdr(raw))

    assert resp.status_code == 200  # không phải 500
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert app.state.agent.readings == []


def test_data_route_non_ascii_key_on_commands_get_is_rejected_not_500(keyed):
    client, _ = keyed

    resp = client.get("/node/v1/commands",
                      headers=_raw_hdr(NON_ASCII_KEY.encode("latin-1")))

    assert resp.status_code == 200
    assert resp.json()["ok"] is False


def test_data_route_unknown_serial_passes_with_info_log(caplog):
    client, app = _make({SERIAL: KEY})
    caplog.set_level(logging.INFO, logger="edge.node_api")

    resp = client.post("/node/v1/measurements", json=_BODY,
                       headers=_hdr(serial="UNKNOWN9", key="whatever"))

    assert resp.status_code == 200
    assert resp.json() == {"ok": True, "accepted": 1}
    assert any("chưa có api_key" in r.getMessage() and r.levelno == logging.INFO
               for r in caplog.records)


def test_data_route_missing_serial_is_rejected(keyed):
    client, _ = keyed

    resp = client.post("/node/v1/measurements", json=_BODY, headers={"X-API-Key": KEY})

    assert resp.json() == {"ok": False, "error": "thiếu header X-Device-Serial"}


# --- /node/v1/hello (ngoại lệ có chủ đích: không gửi khóa vẫn qua) --------


def test_hello_without_key_passes_and_returns_cached_key(keyed):
    client, app = keyed

    resp = client.post("/node/v1/hello", headers=_hdr())

    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["known"] is True
    assert body["api_key"] == KEY
    assert app.state.manager.touched == [SERIAL]


def test_hello_with_right_key_passes(keyed):
    client, _ = keyed

    resp = client.post("/node/v1/hello", headers=_hdr(key=KEY))

    assert resp.status_code == 200
    assert resp.json()["ok"] is True
    assert resp.json()["api_key"] == KEY


def test_hello_with_wrong_key_is_rejected_and_does_not_leak_key(keyed):
    client, app = keyed

    resp = client.post("/node/v1/hello", headers=_hdr(key="x" * 32))

    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert "api_key" not in body
    assert app.state.manager.touched == []


@pytest.mark.parametrize("raw", [
    NON_ASCII_KEY.encode("latin-1"),
    NON_ASCII_KEY.encode("utf-8"),
], ids=["latin1", "utf8"])
def test_hello_with_non_ascii_key_is_rejected_not_500(keyed, raw):
    client, app = keyed

    resp = client.post("/node/v1/hello", headers=_raw_hdr(raw))

    assert resp.status_code == 200  # không phải 500
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert "api_key" not in body
    assert app.state.manager.touched == []


def test_hello_unknown_serial_passes_with_known_false(keyed):
    client, _ = keyed

    resp = client.post("/node/v1/hello", headers=_hdr(serial="UNKNOWN9", key="whatever"))

    body = resp.json()
    assert body["ok"] is True
    assert body["known"] is False
    assert body["api_key"] is None


# --- constant-time compare trên BYTES --------------------------------------


@pytest.mark.parametrize("bad_cached", [12345, ["x"], b"x", 1.5, {"k": "x"}])
def test_key_matches_non_str_cached_returns_false_without_raising(bad_cached):
    # Regression (review round 2): cached không phải str -> cached.encode ném
    # AttributeError -> 500; code cũ `!=` chỉ từ chối.
    assert node_api._key_matches(bad_cached, "x") is False


def test_data_route_non_str_cached_key_is_rejected_not_500():
    client, app = _make({SERIAL: 12345})

    resp = client.post("/node/v1/measurements", json=_BODY, headers=_hdr(key="12345"))

    assert resp.status_code == 200  # không phải 500
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert app.state.agent.readings == []


def test_hello_non_str_cached_key_with_supplied_key_is_rejected_not_500():
    client, app = _make({SERIAL: 12345})

    resp = client.post("/node/v1/hello", headers=_hdr(key="12345"))

    assert resp.status_code == 200  # không phải 500
    body = resp.json()
    assert body["ok"] is False
    assert "sai X-API-Key" in body["error"]
    assert app.state.manager.touched == []


def test_key_matches_unit_behaviour():
    assert node_api._key_matches(KEY, KEY) is True
    assert node_api._key_matches(KEY, "x" * 32) is False
    assert node_api._key_matches(KEY, None) is False
    assert node_api._key_matches(KEY, NON_ASCII_KEY) is False
    assert node_api._key_matches(KEY, "\ud800") is False  # lone surrogate: không ném


def test_auth_uses_hmac_compare_digest_with_bytes_arguments(monkeypatch, keyed):
    client, _ = keyed
    calls = []
    real = node_api.hmac.compare_digest

    def spy(a, b):
        calls.append((a, b))
        return real(a, b)

    monkeypatch.setattr(node_api.hmac, "compare_digest", spy)

    client.post("/node/v1/measurements", json=_BODY, headers=_hdr(key=KEY))
    client.post("/node/v1/hello", headers=_hdr(key=KEY))

    assert len(calls) == 2  # 1 lần cho _auth, 1 lần cho /hello
    for a, b in calls:
        assert isinstance(a, bytes) and isinstance(b, bytes)
        assert a == KEY.encode() and b == KEY.encode()
