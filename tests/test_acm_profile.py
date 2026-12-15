# -*- coding: utf-8 -*-
"""Test profile `EDGE_UPLINK_PROFILE=acm` - KHUNG (plan acm-edge-upgrade, bước 6):
hub Odoo V2 (pcm_ppd_pod), additive, mặc định TẮT.

Phạm vi:
  1. EdgeAgent.start()/stop() theo profile pcm/smt/acm (task nào được tạo, agent.acm
     None hay không), acm KHÔNG gọi /pcm/api/v1/* nào.
  2. _on_value (ghi history, không _pending/outbox) + forward_node_heartbeat dưới acm.
  3. inbound_api dưới acm: /api/command 401 khi chưa có downlink_key,
     /api/latest + /api/stats vẫn 200.
  4. config.Settings.reload(): bảng hot-vs-restart của mọi EDGE_ACM_* key.
  5. settings_api._validate + POST /setup cho mọi luật EDGE_ACM_* / profile acm.
  6. .env.example <-> _FIELDS <-> Settings đồng bộ.
  7. /healthz khóa `acm` + AcmUplink.start() không dùng mạng.

KHÔNG dùng mạng/socket thật: Odoo giả là httpx.MockTransport + spy trên
OdooClient; mọi nơi có thể mở kết nối đều bị vá để fail khi bị gọi."""
import asyncio
import html
import json
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest
from dotenv import dotenv_values
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.config as config
import edge_collector.settings_api as settings_api
from edge_collector import acm_identity
from edge_collector.acm_client import AcmClient
from edge_collector.acm_uplink import AcmUplink
from edge_collector.config import settings
from edge_collector.store import Store

from downlink_signing import DOWNLINK_KEY, DownlinkSigner

pytestmark = pytest.mark.anyio

ENV_EXAMPLE = Path(__file__).resolve().parent.parent / ".env.example"

_PCM_LOOPS = ("_hello_loop", "_config_loop", "_flush_loop", "_sender_loop",
              "_heartbeat_loop", "_print_loop", "_gc_loop")
_ODOO_METHODS = ("hello", "pull_config", "source_status", "measurements", "heartbeat",
                 "print_job_next", "print_job_ack")


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _acm_settings():
    # conftest._restore_settings_singleton khôi phục settings sau mỗi test.
    settings.main_url = "https://odoo.test"
    settings.acm_url = ""


# ======================================================================
# helper dựng EdgeAgent
# ======================================================================

def _make_agent(tmp_path, profile, monkeypatch, fake_loops=True):
    """EdgeAgent thật + Odoo pcm giả. Trả (agent, started, odoo_calls, wire):
    started = tên các vòng nền (giả) đã chạy; odoo_calls = mọi lần gọi một method
    OdooClient (spy); wire = mọi request tới transport của OdooClient."""
    from edge_collector.scheduler import EdgeAgent
    settings.state_dir = tmp_path
    settings.uplink_profile = profile
    settings.mqtt_consumer_enabled = False
    agent = EdgeAgent()
    started = []

    def fake_loop(name):
        async def loop():
            started.append(name)
            await asyncio.Event().wait()
        return loop

    if fake_loops:
        for name in _PCM_LOOPS:
            monkeypatch.setattr(agent, name, fake_loop(name))

    wire = []

    def handler(request):
        wire.append(request.url.path)
        return httpx.Response(503, json={"ok": False})

    agent.odoo._client = httpx.AsyncClient(base_url=settings.main_url,
                                           transport=httpx.MockTransport(handler))
    odoo_calls = []

    def spy(name):
        async def call(*args, **kwargs):
            odoo_calls.append((name, args, kwargs))
            return {"ok": True, "spy": name} if name == "heartbeat" else {"ok": False}
        return call

    for name in _ODOO_METHODS:
        monkeypatch.setattr(agent.odoo, name, spy(name))
    return agent, started, odoo_calls, wire


def _spy_uplink_lifecycle(agent, monkeypatch):
    """Ghi lại start/stop của agent.acm / agent.smt (không chạy thật: smt sẽ gọi mạng)."""
    events = []
    for attr in ("acm", "smt"):
        obj = getattr(agent, attr)
        if obj is None:
            continue
        for meth in ("start", "stop"):
            def make(attr=attr, meth=meth):
                async def fake():
                    events.append("%s.%s" % (attr, meth))
                return fake
            monkeypatch.setattr(obj, meth, make())
    return events


async def _close_agent(agent):
    """Dọn agent không chạy start() (test đồng bộ về mặt vòng nền)."""
    await agent.odoo.aclose()


# ======================================================================
# 1. switch pcm / smt / acm
# ======================================================================

_EXPECTED_BY_PROFILE = {
    "pcm": (set(_PCM_LOOPS), False),
    "smt": ({"_gc_loop"}, False),
    "acm": ({"_gc_loop"}, True),
}


async def test_profile_acm_starts_only_gc_loop_and_drives_acm_lifecycle(tmp_path, monkeypatch):
    agent, started, odoo_calls, wire = _make_agent(tmp_path, "acm", monkeypatch)
    assert isinstance(agent.acm, AcmUplink) and agent.smt is None
    events = _spy_uplink_lifecycle(agent, monkeypatch)

    await agent.start()
    try:
        await asyncio.sleep(0.1)
        assert started == ["_gc_loop"]
        # step 11: the acm row flush loop (RAM -> acm_outbox) is the second, REAL task; it makes
        # no pcm call (checked below with odoo_calls / wire)
        assert len(agent._tasks) == 2
        assert [t.get_coro().__name__ for t in agent._tasks] == ["loop", "_acm_flush_loop"]
        assert events == ["acm.start"]
    finally:
        await agent.stop()

    assert events == ["acm.start", "acm.stop"]
    assert all(t.done() for t in agent._tasks)
    assert odoo_calls == [] and wire == []


async def test_profile_acm_real_loops_make_zero_pcm_calls(tmp_path, monkeypatch):
    """Không giả vòng nào: nếu start() vẫn tạo hello/config/flush/... thì hello_loop
    gọi OdooClient ngay lập tức (xem test đối chứng pcm bên dưới)."""
    agent, _, odoo_calls, wire = _make_agent(tmp_path, "acm", monkeypatch, fake_loops=False)

    await agent.start()
    try:
        await asyncio.sleep(0.3)
        names = [t.get_coro().__name__ for t in agent._tasks]
        # step 11 added _acm_flush_loop (acm_outbox writer, no network); no pcm loop is created
        assert names == ["_gc_loop", "_acm_flush_loop"]
    finally:
        await agent.stop()

    assert odoo_calls == []        # hello / pull_config / measurements / heartbeat / ... KHÔNG gọi
    assert wire == []              # không request nào tới /pcm/api/v1/*
    assert all(t.done() for t in agent._tasks)


async def test_profile_pcm_real_loops_do_call_odoo_control_for_the_acm_zero_call_test(
        tmp_path, monkeypatch):
    """Đối chứng: spy/transport ở trên BẮT được lời gọi khi profile là pcm -
    nếu không, 'acm gọi 0 lần' sẽ đúng vì spy hỏng chứ không phải vì acm tắt."""
    agent, _, odoo_calls, _ = _make_agent(tmp_path, "pcm", monkeypatch, fake_loops=False)

    await agent.start()
    try:
        await asyncio.sleep(0.3)
    finally:
        await agent.stop()

    called = {c[0] for c in odoo_calls}
    assert {"hello", "pull_config"} <= called


async def test_profile_pcm_starts_seven_loops_and_has_no_uplink(tmp_path, monkeypatch):
    agent, started, odoo_calls, _ = _make_agent(tmp_path, "pcm", monkeypatch)
    assert agent.acm is None and agent.smt is None

    await agent.start()
    try:
        await asyncio.sleep(0.1)
        assert sorted(started) == sorted(_PCM_LOOPS)
        assert len(agent._tasks) == 7
    finally:
        await agent.stop()
    assert all(t.done() for t in agent._tasks)


async def test_profile_smt_unchanged_gc_only_and_no_acm(tmp_path, monkeypatch):
    agent, started, odoo_calls, wire = _make_agent(tmp_path, "smt", monkeypatch)
    assert agent.smt is not None and agent.acm is None
    events = _spy_uplink_lifecycle(agent, monkeypatch)

    await agent.start()
    try:
        await asyncio.sleep(0.1)
        assert started == ["_gc_loop"]
        assert events == ["smt.start"]
    finally:
        await agent.stop()

    assert events == ["smt.start", "smt.stop"]
    assert odoo_calls == [] and wire == []


async def test_unknown_profile_falls_back_to_pcm_without_acm(tmp_path, monkeypatch):
    agent, started, _, _ = _make_agent(tmp_path, "coasia", monkeypatch)
    assert agent.acm is None and agent.smt is None

    await agent.start()
    try:
        await asyncio.sleep(0.1)
        assert sorted(started) == sorted(_PCM_LOOPS)
    finally:
        await agent.stop()


async def test_switching_profile_both_ways_each_boot_gets_its_own_task_set(tmp_path, monkeypatch):
    """pcm -> acm -> smt -> acm -> pcm: mỗi lần khởi động lại (profile là restart-
    required) tập vòng nền + agent.acm khớp bảng, stop() sạch."""
    for i, profile in enumerate(("pcm", "acm", "smt", "acm", "pcm")):
        (tmp_path / str(i)).mkdir()
        agent, started, odoo_calls, wire = _make_agent(tmp_path / str(i), profile, monkeypatch)
        loops, has_acm = _EXPECTED_BY_PROFILE[profile]
        assert (agent.acm is not None) is has_acm, profile
        _spy_uplink_lifecycle(agent, monkeypatch)

        await agent.start()
        try:
            await asyncio.sleep(0.05)
            assert set(started) == loops and len(started) == len(loops), profile
        finally:
            await agent.stop()

        assert all(t.done() for t in agent._tasks), profile
        if profile != "pcm":
            assert odoo_calls == [] and wire == [], profile


# ======================================================================
# 2. _on_value + node-heartbeat seam
# ======================================================================

async def test_on_value_acm_writes_history_but_no_pending_and_no_outbox(tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)

    for i in range(3):
        agent._on_value("SER1", "temp", 21.5 + i, None, 0, time.time() + i, True)

    rows = agent.store.history_recent(limit=10)
    assert sorted((r["serial"], r["ch"], r["v"]) for r in rows) == [
        ("SER1", "temp", 21.5), ("SER1", "temp", 22.5), ("SER1", "temp", 23.5)]
    assert agent._pending == {}
    assert agent._last_enqueued == {}
    assert agent.store.outbox_count() == 0
    await _close_agent(agent)


async def test_on_value_pcm_control_fills_pending(tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)

    agent._on_value("SER1", "temp", 21.5, None, 0, 1000.0, True)

    assert agent._pending == {"SER1": [{"ch": "temp", "v": 21.5, "s": None, "q": 0,
                                        "stable": True, "ts": 1_000_000}]}
    assert len(agent.store.history_recent(limit=5)) == 1
    await _close_agent(agent)


async def test_forward_node_heartbeat_acm_returns_not_ok_and_never_calls_odoo(
        tmp_path, monkeypatch):
    agent, _, odoo_calls, wire = _make_agent(tmp_path, "acm", monkeypatch)

    res = await agent.forward_node_heartbeat("NODE1", {"fw": "1.0"})

    assert res["ok"] is False
    assert "acm" in res["error"]
    assert not [c for c in odoo_calls if c[0] == "heartbeat"]
    assert odoo_calls == [] and wire == []
    await _close_agent(agent)


async def test_forward_node_heartbeat_pcm_control_is_forwarded(tmp_path, monkeypatch):
    agent, _, odoo_calls, _ = _make_agent(tmp_path, "pcm", monkeypatch)

    res = await agent.forward_node_heartbeat("NODE1", {"fw": "1.0"})

    assert res == {"ok": True, "spy": "heartbeat"}
    assert odoo_calls == [("heartbeat", ("NODE1", {"fw": "1.0"}), {})]
    await _close_agent(agent)


# ======================================================================
# 3. inbound_api dưới profile acm
# ======================================================================

def _acm_client(agent, signer=None, code=True):
    from edge_collector.app import create_app
    app = create_app()
    app.state.agent = agent          # không chạy lifespan
    app.state.manager = agent.manager
    app.state.store = agent.store
    headers = {"X-Edge-Code": settings.edge_code} if code else {}
    client = TestClient(app, headers=headers)
    if signer is not None:
        client.auth = signer
    return client


_CMD_BODY = {"serial": "NODE1", "channel": "relay_red", "cmd": "on"}


def _spy_driver_lookup(agent, monkeypatch):
    """Ghi lại mỗi lần /api/command đi tới tầng manager (tức là ĐÃ qua xác thực)."""
    reached = []

    def driver_for_channel(serial, ch):
        reached.append((serial, ch))
        return None

    monkeypatch.setattr(agent.manager, "driver_for_channel", driver_for_channel)
    return reached


async def test_api_command_under_acm_is_401_signed_or_unsigned_without_key(tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    assert agent.store.kv_get("downlink_key") is None
    reached = _spy_driver_lookup(agent, monkeypatch)

    signed = _acm_client(agent, DownlinkSigner()).post("/api/command", json=_CMD_BODY)
    unsigned = _acm_client(agent).post("/api/command", json=_CMD_BODY)

    for resp in (signed, unsigned):
        assert resp.status_code == 401
        assert resp.json()["detail"]["status"] == "rejected"
        assert "profile acm" in resp.json()["detail"]["error"]
    assert reached == []
    await _close_agent(agent)


async def test_api_command_under_acm_rejects_signed_request_even_with_stale_downlink_key(
        tmp_path, monkeypatch):
    """Khóa downlink_key cũ (còn sót từ lần ghép pcm_base) KHÔNG mở được đường lệnh
    dưới profile acm - nếu không, Odoo pcm cũ vẫn ghi xuống thiết bị, vòng qua
    EDGE_ACM_COMMANDS=false."""
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    agent.store.kv_set("downlink_key", DOWNLINK_KEY)
    reached = _spy_driver_lookup(agent, monkeypatch)

    resp = _acm_client(agent, DownlinkSigner()).post("/api/command", json=_CMD_BODY)

    assert resp.status_code == 401
    assert resp.json()["detail"]["status"] == "rejected"
    assert "profile acm" in resp.json()["detail"]["error"]
    assert reached == []
    await _close_agent(agent)


@pytest.mark.parametrize("path", ["/api/command", "/api/browse", "/api/source/test"])
async def test_every_signed_write_route_under_acm_is_401_with_stale_key(tmp_path, monkeypatch, path):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    agent.store.kv_set("downlink_key", DOWNLINK_KEY)

    resp = _acm_client(agent, DownlinkSigner()).post(path, json={"serial": "N", "channel": "c"})

    assert resp.status_code == 401 and "profile acm" in resp.json()["detail"]["error"]
    await _close_agent(agent)


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_same_signed_command_still_passes_auth_under_pcm_and_smt(
        tmp_path, monkeypatch, profile):
    """Đối chứng của 2 test trên: ĐÚNG request đó (cùng khóa, cùng chữ ký) qua xác thực
    ở pcm/smt - nên 401 ở acm là do profile, không phải do test dựng sai."""
    agent, _, _, _ = _make_agent(tmp_path, profile, monkeypatch)
    agent.store.kv_set("downlink_key", DOWNLINK_KEY)
    reached = _spy_driver_lookup(agent, monkeypatch)

    resp = _acm_client(agent, DownlinkSigner()).post("/api/command", json=_CMD_BODY)

    assert resp.status_code != 401
    assert reached == [("NODE1", "relay_red")]
    await _close_agent(agent)


async def test_signed_read_route_under_acm_is_401_but_unsigned_read_stays_200(tmp_path, monkeypatch):
    """Ngoại lệ tablet chỉ dành cho request KHÔNG ký; có chữ ký dưới acm thì bị từ chối."""
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    agent.store.kv_set("downlink_key", DOWNLINK_KEY)
    url = "/api/latest?serial=N&ch=t"

    signed = _acm_client(agent, DownlinkSigner()).get(url)
    unsigned = _acm_client(agent).get(url)

    assert signed.status_code == 401 and "profile acm" in signed.json()["detail"]["error"]
    assert unsigned.status_code == 200
    await _close_agent(agent)


async def test_signed_read_route_under_pcm_control_is_200(tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)
    agent.store.kv_set("downlink_key", DOWNLINK_KEY)

    resp = _acm_client(agent, DownlinkSigner()).get("/api/latest?serial=N&ch=t")

    assert resp.status_code == 200
    await _close_agent(agent)


@pytest.mark.parametrize("url", ["/api/latest?serial=N&ch=t", "/api/stats?serial=N&ch=t"])
async def test_api_read_routes_under_acm_stay_200_with_or_without_code(tmp_path, monkeypatch, url):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)

    no_header = _acm_client(agent, code=False).get(url)
    with_code = _acm_client(agent).get(url)

    assert no_header.status_code == 200 and with_code.status_code == 200
    assert no_header.json() == with_code.json()
    await _close_agent(agent)


async def test_api_latest_under_acm_returns_history_written_by_on_value(tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    agent._on_value("N", "t", 7.25, None, 0, time.time(), True)

    body = _acm_client(agent, code=False).get("/api/latest?serial=N&ch=t").json()

    assert body["never"] is False and body["v"] == 7.25
    await _close_agent(agent)


# ======================================================================
# 4. config: bảng hot vs restart
# ======================================================================

# (env key, thuộc tính Settings, mặc định, [(env thô, giá trị mong đợi)], rác, sentinel)
_HOT = [
    ("EDGE_ACM_NAME", "acm_name", "",
     [("Edge A", "Edge A"), ("  padded  ", "padded"), ("n" * 64, "n" * 64),
      ("n" * 65, "n" * 64), ("n" * 500, "n" * 64)],            # .env sửa tay: cắt, không bỏ
     [], "sentinel-name"),
    ("EDGE_ACM_CONTACT", "acm_contact", "",
     [("ops@x.test", "ops@x.test"), (" c ", "c"), ("c" * 128, "c" * 128),
      ("c" * 129, "c" * 128), ("c" * 500, "c" * 128)],
     [], "sentinel-contact"),
    ("EDGE_ACM_SOURCES_FILE", "acm_sources_file", "", [("/data/s.json", "/data/s.json")],
     [], "/sentinel.json"),
    ("EDGE_ACM_SERIAL_PREFIX", "acm_serial_prefix", "", [("PC190-", "PC190-")],
     [], "SENT-"),
    ("EDGE_ACM_COMMANDS", "acm_commands", False,
     [("true", True), ("1", True), ("YES", True), ("on", True), ("false", False)],
     ["maybe", "2"], True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "acm_cmd_suppress_s", 2.0,
     [("5", 5.0), ("0.5", 0.5), ("0", 0.0)],
     ["abc", "nan", "inf", "-inf", "-1", "-0.5", "1e999"], 77.0),
    ("EDGE_ACM_REPLAY_WINDOW_S", "acm_replay_window_s", 0,
     [("30", 30), ("0", 0), ("86400", 86400)],
     ["abc", "1.5", " ", "-1", "-5", "86401", "99999999999"], 999),
    ("EDGE_ACM_MAX_NODES", "acm_max_nodes", 200, [("10", 10), ("1", 1), ("10000", 10000)],
     ["abc", "2.5", " ", "0", "-1", "-7", "10001", "99999999999"], 999),
    ("EDGE_ACM_MAX_CHANNELS", "acm_max_channels", 64, [("8", 8), ("1", 1), ("10000", 10000)],
     ["abc", "2.5", " ", "0", "-1", "-7", "10001", "99999999999"], 999),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "acm_outbox_max_rows", 1_000_000,
     [("5000", 5000), ("0", 0), ("1000000000", 10 ** 9)],
     ["abc", "2.5", " ", "-1", "1000000001", "99999999999"], 4242),
]
_HOT_APPLY = [pytest.param(k, a, raw, exp, s, id="%s=%s" % (k, raw))
              for k, a, _d, cases, _g, s in _HOT for raw, exp in cases]
_HOT_RESET = [pytest.param(k, a, d, s, raw, id="%s=%r" % (k, raw))
              for k, a, d, _c, garbage, s in _HOT
              for raw in ([""] + garbage + [None])]


@pytest.mark.parametrize("key,attr,raw,expected,sentinel", _HOT_APPLY)
def test_acm_hot_key_is_applied_in_place_by_reload(monkeypatch, key, attr, raw, expected, sentinel):
    obj = config.settings
    setattr(obj, attr, sentinel)       # khác cả mặc định lẫn giá trị mong đợi
    monkeypatch.setenv(key, raw)

    config.settings.reload()

    assert config.settings is obj
    got = getattr(config.settings, attr)
    assert got == expected and type(got) is type(expected)
    assert key not in config.RESTART_REQUIRED_KEYS


@pytest.mark.parametrize("key,attr,default,sentinel,raw", _HOT_RESET)
def test_acm_hot_key_blank_unset_or_garbage_resets_to_safe_default(
        monkeypatch, key, attr, default, sentinel, raw):
    """Quy tắc outbox_max_rows: ô trống/xoá/rác KHÔNG được giữ giá trị cũ."""
    setattr(config.settings, attr, sentinel)
    if raw is None:
        monkeypatch.delenv(key, raising=False)
    else:
        monkeypatch.setenv(key, raw)

    config.settings.reload()

    got = getattr(config.settings, attr)
    assert got == default and type(got) is type(default)


@pytest.mark.parametrize("key,attr,raw,default", [
    ("EDGE_ACM_MAX_NODES", "acm_max_nodes", "0", 200),
    ("EDGE_ACM_MAX_NODES", "acm_max_nodes", "-7", 200),
    ("EDGE_ACM_MAX_NODES", "acm_max_nodes", "10001", 200),
    ("EDGE_ACM_MAX_CHANNELS", "acm_max_channels", "0", 64),
    ("EDGE_ACM_MAX_CHANNELS", "acm_max_channels", "-7", 64),
    ("EDGE_ACM_MAX_CHANNELS", "acm_max_channels", "10001", 64),
    ("EDGE_ACM_REPLAY_WINDOW_S", "acm_replay_window_s", "-5", 0),
    ("EDGE_ACM_REPLAY_WINDOW_S", "acm_replay_window_s", "86401", 0),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "acm_outbox_max_rows", "-1", 1_000_000),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "acm_outbox_max_rows", "1000000001", 1_000_000),
])
def test_acm_int_key_out_of_range_resets_to_the_default_not_to_a_bound(
        monkeypatch, key, attr, raw, default):
    """Round 2: không kẹp về biên (0 nodes -> 1, -5 replay -> 0 từng xảy ra)."""
    setattr(config.settings, attr, 500)
    monkeypatch.setenv(key, raw)

    config.settings.reload()

    assert getattr(config.settings, attr) == default


def test_acm_outbox_max_rows_negative_becomes_the_safe_cap_not_unlimited(monkeypatch):
    """Step 16d: a negative value falls back to the 1_000_000 cap (before: 0 = unlimited, the
    unsafe direction). Only an explicit 0 means unlimited."""
    config.settings.acm_outbox_max_rows = 100
    monkeypatch.setenv("EDGE_ACM_OUTBOX_MAX_ROWS", "-1")

    config.settings.reload()

    assert config.settings.acm_outbox_max_rows == 1_000_000 != 0


def test_acm_outbox_max_rows_explicit_zero_stays_unlimited_and_default_constant_is_pinned(
        monkeypatch):
    """Step 16d: an existing .env with EDGE_ACM_OUTBOX_MAX_ROWS=0 keeps meaning unlimited; the
    default constant is 1_000_000 (~110 MB at ~107 bytes per row)."""
    assert config.ACM_OUTBOX_MAX_ROWS_DEFAULT == 1_000_000
    config.settings.acm_outbox_max_rows = 100
    monkeypatch.setenv("EDGE_ACM_OUTBOX_MAX_ROWS", "0")

    config.settings.reload()

    assert config.settings.acm_outbox_max_rows == 0


def test_acm_reload_with_clean_env_puts_every_hot_key_on_its_default():
    for _k, attr, _d, _c, _g, sentinel in _HOT:
        setattr(config.settings, attr, sentinel)

    config.settings.reload()               # conftest đã xoá mọi EDGE_*

    assert {a: getattr(config.settings, a) for _k, a, *_ in _HOT} == {a: d for _k, a, d, *_ in _HOT}


def test_acm_url_is_restart_required_and_reload_never_changes_it(monkeypatch):
    assert "EDGE_ACM_URL" in config.RESTART_REQUIRED_KEYS
    config.settings.acm_url = "https://old.example"
    monkeypatch.setenv("EDGE_ACM_URL", "https://new.example")

    config.settings.reload()

    assert config.settings.acm_url == "https://old.example"
    monkeypatch.delenv("EDGE_ACM_URL")
    config.settings.reload()
    assert config.settings.acm_url == "https://old.example"


def test_acm_hot_table_plus_url_covers_every_acm_field_row():
    """Thêm EDGE_ACM_* mới mà quên bảng hot/restart -> đỏ ở đây."""
    fields = {f["key"] for f in settings_api._FIELDS if f["key"].startswith("EDGE_ACM_")}
    assert fields == {k for k, *_ in _HOT} | {"EDGE_ACM_URL"}


def test_acm_defaults_of_a_fresh_settings_object():
    fresh = config.Settings()
    assert (fresh.acm_commands, fresh.acm_cmd_suppress_s, fresh.acm_replay_window_s,
            fresh.acm_max_nodes, fresh.acm_max_channels, fresh.acm_outbox_max_rows) == (
        False, 2.0, 0, 200, 64, 1_000_000)
    assert config.UPLINK_PROFILES == ("pcm", "smt", "acm")


# ======================================================================
# 5. settings_api._validate + POST /setup
# ======================================================================

def _base_values(**over):
    values = {f["key"]: f["default"] for f in settings_api._FIELDS}
    values.update(over)
    return values


def test_validate_accepts_the_untouched_defaults():
    assert settings_api._validate(_base_values()) == {}


_ACM_URL = "https://odoo.example.com"


@pytest.mark.parametrize("over", [
    {},
    {"EDGE_UPLINK_PROFILE": "pcm"},
    {"EDGE_UPLINK_PROFILE": ""},
    {"EDGE_UPLINK_PROFILE": "smt", "EDGE_SMT_KEY": "k", "EDGE_MAIN_URL": _ACM_URL},
    {"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": _ACM_URL},
    {"EDGE_UPLINK_PROFILE": "ACM", "EDGE_ACM_URL": _ACM_URL},
    {"EDGE_UPLINK_PROFILE": " acm ", "EDGE_ACM_URL": "  " + _ACM_URL + "  "},
    {"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": _ACM_URL + ":8443/sub/"},
    {"EDGE_UPLINK_PROFILE": "pcm", "EDGE_ACM_URL": _ACM_URL},       # https hợp lệ ở mọi profile
    {"EDGE_UPLINK_PROFILE": "smt", "EDGE_SMT_KEY": "k", "EDGE_MAIN_URL": _ACM_URL,
     "EDGE_ACM_URL": _ACM_URL},
])
def test_validate_profile_and_url_valid_combinations(over):
    assert settings_api._validate(_base_values(**over)) == {}


@pytest.mark.parametrize("over,bad_key", [
    ({"EDGE_UPLINK_PROFILE": "acm"}, "EDGE_ACM_URL"),                                   # thiếu URL
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "   "}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "http://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "http://localhost:8069"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "ftp://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "pcm", "EDGE_ACM_URL": "http://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "smt", "EDGE_SMT_KEY": "k", "EDGE_MAIN_URL": _ACM_URL,
      "EDGE_ACM_URL": "http://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_ACM_URL": "mqtt://broker"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "foo"}, "EDGE_UPLINK_PROFILE"),
    ({"EDGE_UPLINK_PROFILE": "acm2", "EDGE_ACM_URL": _ACM_URL}, "EDGE_UPLINK_PROFILE"),
])
def test_validate_profile_and_url_invalid_combinations(over, bad_key):
    errors = settings_api._validate(_base_values(**over))

    assert set(errors) == {bad_key}


def test_validate_unknown_profile_message_names_acm():
    errors = settings_api._validate(_base_values(EDGE_UPLINK_PROFILE="foo"))
    assert errors["EDGE_UPLINK_PROFILE"] == ["Must be pcm or smt (or acm)"]


def test_validate_acm_profile_https_rule_reports_its_own_message_and_only_one_error():
    """Profile acm + URL xấu/trống: MỘT lỗi, mở đầu bằng thông báo của profile acm.
    Profile khác + URL xấu: MỘT lỗi chung ("plain https:// URL ... or be left blank")."""
    for url in ("http://odoo.example.com", ""):
        errors = settings_api._validate(_base_values(EDGE_UPLINK_PROFILE="acm", EDGE_ACM_URL=url))
        assert len(errors["EDGE_ACM_URL"]) == 1, url
        assert errors["EDGE_ACM_URL"][0].startswith("Profile acm requires an https:// Odoo V2 URL")
    other = settings_api._validate(_base_values(EDGE_ACM_URL="http://odoo.example.com"))
    assert len(other["EDGE_ACM_URL"]) == 1
    assert other["EDGE_ACM_URL"][0].startswith("Must be a plain https:// URL")
    assert other["EDGE_ACM_URL"][0].endswith("or be left blank")


# ----------------------------------------------------------------------
# normalize_acm_url (round 2): bảng đúng/sai + _validate dùng CHUNG hàm đó
# ----------------------------------------------------------------------

_URL_VALID = [
    ("https://odoo.example", "https://odoo.example"),
    ("https://odoo.example/", "https://odoo.example"),
    ("https://odoo.example///", "https://odoo.example"),
    ("https://odoo.example:8443/v2/", "https://odoo.example:8443/v2"),
    ("https://odoo.example:65535", "https://odoo.example:65535"),
    ("https://odoo.example:1", "https://odoo.example:1"),
    ("https://[::1]:1/x/", "https://[::1]:1/x"),
    ("https://odoo.example/a//b/", "https://odoo.example/a//b"),
    ("HTTPS://Odoo.Example", "https://Odoo.Example"),
    ("HtTpS://odoo.example/v2", "https://odoo.example/v2"),
    ("  https://odoo.example/v2/  ", "https://odoo.example/v2"),
    ("\thttps://odoo.example\n", "https://odoo.example"),      # chỉ trim ĐẦU/CUỐI, không phải bên trong
    ("https://127.0.0.1:8443", "https://127.0.0.1:8443"),
    ("https://[::1]:8443/x", "https://[::1]:8443/x"),
    ("https://xn--e1afmkfd.example", "https://xn--e1afmkfd.example"),
]
_URL_INVALID = [
    "", "   ", "https://", "https:///x", "https://[::1", "https://host/ path",
    "https://evil@host", "https://a:b@host:8443", "https://:pw@host", "https://@host",
    "https://host@evil.example", "https://host#frag", "https://host/#frag",
    "https://host?x=1", "https://host/?", "https://host/#", "https://host/p?x=1#f",
    "http://x", "http://odoo.example.com", "//host", "hxxps://x", "host.example",
    "ftp://host", "mqtt://host", "https:/host", "https:host", "https://:8443",
    "https://host:99999", "https://host:65536", "https://host:abc", "https://host:-1",
    "https://host:0", "https://host:0/x", "https://host:", "https://host:/x", "https://[::1]:",
    "https://[::1]:0",                                           # cổng 0 / cổng rỗng
    "https://a.example\\b", "https://host\\", "https://host/a\\b", "https://host\\@evil.example/",
    "\\\\host", "https://host/p\\", "https:\\\\host",            # dấu \ ở bất kỳ đâu
    "https://ho st", "https://ho\tst", "https://ho\nst", "https://ho\rst", "https://ho\x00st",
    "https://ho\x1fst", "https://ho\x7fst", "https://ho st", "https://ho st",
    "https://host\x00", "https://host\x7f",                  # cuối chuỗi nhưng KHÔNG phải khoảng trắng
    "https://host/pa th", "https://host/a\tb", "https://host/a b", "https://host/a\x01b",
    None, 5, 5.5, b"https://host", ["https://host"], {"u": "https://host"},
]


@pytest.mark.parametrize("raw,expected", _URL_VALID)
def test_normalize_acm_url_valid(raw, expected):
    assert config.normalize_acm_url(raw) == expected


@pytest.mark.parametrize("raw", _URL_INVALID, ids=[repr(u) for u in _URL_INVALID])
def test_normalize_acm_url_invalid_is_fail_closed_empty_string(raw):
    assert config.normalize_acm_url(raw) == ""


def test_normalize_acm_url_rejects_non_str_even_when_its_str_would_be_a_valid_url():
    class Looks:
        def __str__(self):
            return "https://odoo.example"

    assert config.normalize_acm_url(Looks()) == ""
    assert config.normalize_acm_url(Path("https://odoo.example")) == ""


@pytest.mark.parametrize("raw", [u for u in _URL_INVALID if isinstance(u, str) and u.strip()],
                         ids=lambda u: repr(u))
@pytest.mark.parametrize("profile", ["pcm", "acm"])
def test_validate_rejects_exactly_what_normalize_rejects_non_blank(profile, raw):
    errors = settings_api._validate(_base_values(EDGE_UPLINK_PROFILE=profile, EDGE_ACM_URL=raw))

    assert "EDGE_ACM_URL" in errors
    if "\n" not in raw and "\r" not in raw:
        assert len(errors["EDGE_ACM_URL"]) == 1


@pytest.mark.parametrize("raw,_norm", [c for c in _URL_VALID if "\n" not in c[0]])  # \n: luật riêng
@pytest.mark.parametrize("profile", ["pcm", "acm"])
def test_validate_accepts_exactly_what_normalize_accepts(profile, raw, _norm):
    assert settings_api._validate(_base_values(EDGE_UPLINK_PROFILE=profile, EDGE_ACM_URL=raw)) == {}


def test_validate_blank_acm_url_valid_unless_profile_acm():
    assert settings_api._validate(_base_values(EDGE_ACM_URL="  ")) == {}
    assert set(settings_api._validate(_base_values(EDGE_UPLINK_PROFILE="acm",
                                                   EDGE_ACM_URL="  "))) == {"EDGE_ACM_URL"}


def test_acm_url_from_env_accepts_and_normalises_without_warning(monkeypatch, caplog):
    monkeypatch.setenv("EDGE_ACM_URL", "HTTPS://Odoo.Example:8443/v2/")

    with caplog.at_level("WARNING"):
        got = config._acm_url_from_env()

    assert got == "https://Odoo.Example:8443/v2"
    assert caplog.records == []


@pytest.mark.parametrize("raw", [None, "", "   "])
def test_acm_url_from_env_blank_or_unset_is_empty_and_silent(monkeypatch, caplog, raw):
    if raw is None:
        monkeypatch.delenv("EDGE_ACM_URL", raising=False)
    else:
        monkeypatch.setenv("EDGE_ACM_URL", raw)

    with caplog.at_level("WARNING"):
        assert config._acm_url_from_env() == ""

    assert caplog.records == []


@pytest.mark.parametrize("raw", [
    "http://user:SECRETPW@evil.example/?token=TOPSECRET#frag",
    "https://user:SECRETPW@evil.example/",
    "https://evil.example/?token=TOPSECRET",
    "https://evil.example/#TOPSECRET",
    "https://evil.example:99999/TOPSECRET",
    "ftp://evil.example/TOPSECRET",
])
def test_acm_url_from_env_rejected_value_is_empty_and_never_logged(monkeypatch, caplog, raw):
    monkeypatch.setenv("EDGE_ACM_URL", raw)

    with caplog.at_level("WARNING"):
        got = config._acm_url_from_env()

    assert got == ""
    assert len(caplog.records) == 1 and caplog.records[0].levelname == "WARNING"
    logged = caplog.text + " ".join(str(a) for r in caplog.records for a in (r.args or ()))
    for needle in ("SECRETPW", "TOPSECRET", "evil.example", "http://", "https://evil", "ftp://"):
        assert needle not in logged, needle
    assert "EDGE_ACM_URL" in caplog.records[0].getMessage()


async def test_rejected_env_url_leaves_acm_disabled_and_sends_nothing(tmp_path, monkeypatch, caplog):
    """Chuỗi fail-closed: env sai -> acm_url "" -> status "disabled" -> start() không dùng mạng."""
    monkeypatch.setenv("EDGE_ACM_URL", "https://user:SECRETPW@evil.example/")
    settings.acm_url = config._acm_url_from_env()
    up = AcmUplink(Store(tmp_path / "acm.db"))

    assert settings.acm_url == ""
    assert up.status() == {"state": "disabled"}
    for target in (httpx.AsyncClient, httpx.Client):
        monkeypatch.setattr(target, "send", lambda *a, **k: (_ for _ in ()).throw(
            AssertionError("network used")))
    monkeypatch.setattr(socket.socket, "connect", lambda *a, **k: (_ for _ in ()).throw(
        AssertionError("network used")))
    with caplog.at_level("WARNING", logger="edge.acm_uplink"):
        await up.start()
        await up.stop()
    assert "SECRETPW" not in caplog.text


_ACM_ATTRS = ("acm_url", "acm_name", "acm_contact", "acm_serial_prefix", "acm_commands",
              "acm_cmd_suppress_s", "acm_replay_window_s", "acm_max_nodes", "acm_max_channels",
              "acm_outbox_max_rows")


def _import_time_settings(env):
    """Nạp config.py trong MỘT tiến trình con sạch (giá trị mặc định lớp Settings được tính
    lúc import) - không reload module trong pytest nên singleton `settings` nguyên vẹn."""
    code = ("import json; from edge_collector.config import settings as s; "
            "print(json.dumps({a: getattr(s, a) for a in %r}))" % (_ACM_ATTRS,))
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("EDGE_")}
    full_env.update(env, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run([sys.executable, "-c", code], cwd=str(ENV_EXAMPLE.parent), env=full_env,
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1]), proc.stderr


def test_import_time_settings_normalise_truncate_and_keep_boundary_values():
    got, stderr = _import_time_settings({
        "EDGE_ACM_URL": "HTTPS://Odoo.Example:8443/v2/", "EDGE_ACM_NAME": "n" * 100,
        "EDGE_ACM_CONTACT": "c" * 300, "EDGE_ACM_SERIAL_PREFIX": " P1- ",
        "EDGE_ACM_COMMANDS": "yes", "EDGE_ACM_CMD_SUPPRESS_S": "3.5",
        "EDGE_ACM_REPLAY_WINDOW_S": "86400", "EDGE_ACM_MAX_NODES": "10000",
        "EDGE_ACM_MAX_CHANNELS": "10000", "EDGE_ACM_OUTBOX_MAX_ROWS": "1000000000"})

    assert got == {"acm_url": "https://Odoo.Example:8443/v2", "acm_name": "n" * 64,
                   "acm_contact": "c" * 128, "acm_serial_prefix": "P1-", "acm_commands": True,
                   "acm_cmd_suppress_s": 3.5, "acm_replay_window_s": 86400,
                   "acm_max_nodes": 10000, "acm_max_channels": 10000,
                   "acm_outbox_max_rows": 10 ** 9}
    assert "EDGE_ACM_URL" not in stderr


@pytest.mark.parametrize("raw,expected", [
    ("0", 0),                      # an existing .env with =0 stays unlimited at boot
    ("1", 1), ("5000", 5000), ("1000000000", 10 ** 9),
    ("", 1_000_000), ("-1", 1_000_000), ("abc", 1_000_000), ("1000000001", 1_000_000),
])
def test_import_time_outbox_max_rows_zero_stays_unlimited_and_rejected_values_get_the_cap(
        raw, expected):
    """The class attribute (boot-time value) has its own _int_in call, separate from reload():
    its lower bound must stay 0 so `EDGE_ACM_OUTBOX_MAX_ROWS=0` is not turned into the cap."""
    got, _stderr = _import_time_settings({"EDGE_ACM_OUTBOX_MAX_ROWS": raw})

    assert got["acm_outbox_max_rows"] == expected


def test_import_time_outbox_max_rows_unset_is_the_default_cap():
    got, _stderr = _import_time_settings({})

    assert got["acm_outbox_max_rows"] == 1_000_000


@pytest.mark.parametrize("bad", ["rejected-range", "garbage"])
def test_import_time_settings_rejected_values_fall_back_to_defaults_and_fail_closed(bad):
    if bad == "rejected-range":
        ints = {"EDGE_ACM_REPLAY_WINDOW_S": "86401", "EDGE_ACM_MAX_NODES": "0",
                "EDGE_ACM_MAX_CHANNELS": "-3", "EDGE_ACM_OUTBOX_MAX_ROWS": "1000000001"}
    else:
        ints = {"EDGE_ACM_REPLAY_WINDOW_S": "abc", "EDGE_ACM_MAX_NODES": "1.5",
                "EDGE_ACM_MAX_CHANNELS": " ", "EDGE_ACM_OUTBOX_MAX_ROWS": "x"}

    got, stderr = _import_time_settings({
        "EDGE_ACM_URL": "https://user:SECRETPW@evil.example/?token=TOPSECRET",
        "EDGE_ACM_CMD_SUPPRESS_S": "nan", **ints})

    assert got["acm_url"] == ""
    assert (got["acm_replay_window_s"], got["acm_max_nodes"], got["acm_max_channels"],
            got["acm_outbox_max_rows"], got["acm_cmd_suppress_s"]) == (0, 200, 64, 1_000_000, 2.0)
    assert "EDGE_ACM_URL" in stderr                       # cảnh báo có phát ra
    for needle in ("SECRETPW", "TOPSECRET", "evil.example"):
        assert needle not in stderr, needle


def test_post_setup_accepts_uppercase_scheme_url_and_saved_value_normalises(client, tmp_path):
    resp = client.post("/setup", data=_form(EDGE_UPLINK_PROFILE="acm",
                                            EDGE_ACM_URL="HTTPS://Odoo.Example/v2/"))

    assert resp.status_code == 200
    saved = dotenv_values(str(tmp_path / ".env"))["EDGE_ACM_URL"]
    assert config.normalize_acm_url(saved) == "https://Odoo.Example/v2"


@pytest.mark.parametrize("key,value,valid", [
    # tiền tố serial: [A-Za-z0-9][A-Za-z0-9._-]{0,15}, rỗng hợp lệ
    ("EDGE_ACM_SERIAL_PREFIX", "", True),
    ("EDGE_ACM_SERIAL_PREFIX", "   ", True),
    ("EDGE_ACM_SERIAL_PREFIX", "A", True),
    ("EDGE_ACM_SERIAL_PREFIX", "PC190-", True),
    ("EDGE_ACM_SERIAL_PREFIX", "a.b_c-d", True),
    ("EDGE_ACM_SERIAL_PREFIX", "9", True),
    ("EDGE_ACM_SERIAL_PREFIX", "A" * 16, True),
    ("EDGE_ACM_SERIAL_PREFIX", "A" * 17, False),
    ("EDGE_ACM_SERIAL_PREFIX", "A" + "-" * 15, True),
    ("EDGE_ACM_SERIAL_PREFIX", "A" + "-" * 16, False),
    ("EDGE_ACM_SERIAL_PREFIX", ".A", False),
    ("EDGE_ACM_SERIAL_PREFIX", "-A", False),
    ("EDGE_ACM_SERIAL_PREFIX", "_A", False),
    ("EDGE_ACM_SERIAL_PREFIX", "A B", False),
    ("EDGE_ACM_SERIAL_PREFIX", "A/B", False),
    ("EDGE_ACM_SERIAL_PREFIX", "Ä1", False),
    ("EDGE_ACM_SERIAL_PREFIX", "A\n", False),         # xuống dòng bị chặn (giá trị không được trim trước)
    # tên <= 64, liên hệ <= 128 (đếm sau khi trim)
    ("EDGE_ACM_NAME", "", True),
    ("EDGE_ACM_NAME", "n" * 64, True),
    ("EDGE_ACM_NAME", "n" * 65, False),
    ("EDGE_ACM_NAME", " " + "n" * 64 + " ", True),
    ("EDGE_ACM_NAME", "ê" * 64, True),
    ("EDGE_ACM_NAME", "ê" * 65, False),
    ("EDGE_ACM_CONTACT", "c" * 128, True),
    ("EDGE_ACM_CONTACT", "c" * 129, False),
    ("EDGE_ACM_CONTACT", " " + "c" * 128 + " ", True),
    ("EDGE_ACM_CONTACT", "", True),
    # số nguyên (min theo từng key); trống = mặc định = hợp lệ
    ("EDGE_ACM_REPLAY_WINDOW_S", "", True),
    ("EDGE_ACM_REPLAY_WINDOW_S", "0", True),
    ("EDGE_ACM_REPLAY_WINDOW_S", " 120 ", True),
    ("EDGE_ACM_REPLAY_WINDOW_S", "-1", False),
    ("EDGE_ACM_REPLAY_WINDOW_S", "1.5", False),
    ("EDGE_ACM_REPLAY_WINDOW_S", "abc", False),
    ("EDGE_ACM_MAX_NODES", "", True),
    ("EDGE_ACM_MAX_NODES", "1", True),
    ("EDGE_ACM_MAX_NODES", "0", False),
    ("EDGE_ACM_MAX_NODES", "-3", False),
    ("EDGE_ACM_MAX_NODES", "x", False),
    ("EDGE_ACM_MAX_CHANNELS", "", True),
    ("EDGE_ACM_MAX_CHANNELS", "1", True),
    ("EDGE_ACM_MAX_CHANNELS", "0", False),
    ("EDGE_ACM_MAX_CHANNELS", "-3", False),
    ("EDGE_ACM_MAX_CHANNELS", "2.0", False),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "", True),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "0", True),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "100000", True),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "-1", False),
    ("EDGE_ACM_OUTBOX_MAX_ROWS", "many", False),
    # số thực hữu hạn >= 0
    ("EDGE_ACM_CMD_SUPPRESS_S", "", True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "0", True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "2", True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "0.5", True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "1e3", True),
    ("EDGE_ACM_CMD_SUPPRESS_S", "-0.1", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "nan", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "NaN", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "inf", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "-inf", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "1e999", False),
    ("EDGE_ACM_CMD_SUPPRESS_S", "abc", False),
    # bool
    ("EDGE_ACM_COMMANDS", "", True),
    ("EDGE_ACM_COMMANDS", "true", True),
    ("EDGE_ACM_COMMANDS", "false", True),
    ("EDGE_ACM_COMMANDS", "TRUE", True),
    ("EDGE_ACM_COMMANDS", "1", True),
    ("EDGE_ACM_COMMANDS", "0", True),
    ("EDGE_ACM_COMMANDS", "yes", True),
    ("EDGE_ACM_COMMANDS", "no", True),
    ("EDGE_ACM_COMMANDS", "on", True),
    ("EDGE_ACM_COMMANDS", "off", True),
    ("EDGE_ACM_COMMANDS", "maybe", False),
    ("EDGE_ACM_COMMANDS", "2", False),
    ("EDGE_ACM_COMMANDS", "truee", False),
    # đường dẫn file nguồn: chuỗi tự do (chỉ cấm xuống dòng)
    ("EDGE_ACM_SOURCES_FILE", "", True),
    ("EDGE_ACM_SOURCES_FILE", "/data/acm sources.json", True),
    ("EDGE_ACM_SOURCES_FILE", "a\nb", False),
])
@pytest.mark.parametrize("profile", ["pcm", "acm"])
def test_validate_acm_field_rules_are_profile_independent(profile, key, value, valid):
    over = {key: value, "EDGE_UPLINK_PROFILE": profile}
    if profile == "acm":
        over["EDGE_ACM_URL"] = _ACM_URL

    errors = settings_api._validate(_base_values(**over))

    assert errors == {} if valid else set(errors) == {key}


_INT_BOUNDS = {   # key -> (attr, lo, hi, default)
    "EDGE_ACM_REPLAY_WINDOW_S": ("acm_replay_window_s", 0, 86400, 0),
    "EDGE_ACM_MAX_NODES": ("acm_max_nodes", 1, 10000, 200),
    "EDGE_ACM_MAX_CHANNELS": ("acm_max_channels", 1, 10000, 64),
    "EDGE_ACM_OUTBOX_MAX_ROWS": ("acm_outbox_max_rows", 0, 10 ** 9, 1_000_000),
}


def test_int_bounds_table_matches_the_production_constants():
    assert {k: (v[1], v[2]) for k, v in _INT_BOUNDS.items()} == dict(settings_api._ACM_INT_FIELDS)
    assert {v[0]: v[3] for v in _INT_BOUNDS.values()} == {
        a: d for _k, a, d, *_ in _HOT if a in {v[0] for v in _INT_BOUNDS.values()}}


@pytest.mark.parametrize("key", sorted(_INT_BOUNDS))
def test_validate_int_bounds_lo_hi_and_one_beyond(key):
    _attr, lo, hi, _d = _INT_BOUNDS[key]
    cases = [(lo - 1, False), (lo, True), (lo + 1, True), (hi - 1, True), (hi, True), (hi + 1, False),
             (hi * 1000, False)]

    for value, valid in cases:
        errors = settings_api._validate(_base_values(**{key: str(value)}))
        assert (errors == {}) if valid else (set(errors) == {key}), (key, value)
        if not valid:
            assert errors[key] == ["Must be an integer between %d and %d" % (lo, hi)]


_PARITY_RAW = ["", "  ", "-5", "-1", "0", "1", "2", "7", " 7 ", "+3", "1_0", "0x10", "abc", "1.5",
               "1e3", "٣", str(10 ** 30), "86400", "86401", "10000", "10001", "1000000000",
               "1000000001"]


@pytest.mark.parametrize("key", sorted(_INT_BOUNDS))
@pytest.mark.parametrize("raw", _PARITY_RAW + ["__lo-1", "__lo", "__hi", "__hi+1"])
def test_validate_vs_reload_parity_for_every_acm_int_key(monkeypatch, key, raw):
    """Giá trị _validate nhận phải ra khỏi reload() NGUYÊN VẸN; giá trị nó từ chối phải ra
    ĐÚNG mặc định (không kẹp biên); trống hợp lệ + ra mặc định."""
    attr, lo, hi, default = _INT_BOUNDS[key]
    raw = {"__lo-1": str(lo - 1), "__lo": str(lo), "__hi": str(hi), "__hi+1": str(hi + 1)}.get(raw, raw)
    errors = settings_api._validate(_base_values(**{key: raw}))
    setattr(config.settings, attr, 500)
    monkeypatch.setenv(key, raw)

    config.settings.reload()

    got = getattr(config.settings, attr)
    if not raw.strip():
        assert errors == {} and got == default
    elif errors:
        assert set(errors) == {key} and got == default, (key, raw)
    else:
        assert got == int(raw) and lo <= got <= hi, (key, raw)


@pytest.mark.parametrize("key,attr,limit", [("EDGE_ACM_NAME", "acm_name", 64),
                                            ("EDGE_ACM_CONTACT", "acm_contact", 128)])
def test_validate_vs_reload_parity_for_name_and_contact_length(monkeypatch, key, attr, limit):
    for n in (limit - 1, limit, limit + 1, limit * 3):
        raw = "x" * n
        errors = settings_api._validate(_base_values(**{key: raw}))
        monkeypatch.setenv(key, raw)
        setattr(config.settings, attr, "sentinel")

        config.settings.reload()

        got = getattr(config.settings, attr)
        if n <= limit:
            assert errors == {} and got == raw, n
        else:
            assert set(errors) == {key} and got == "x" * limit, n


# -- POST /setup -------------------------------------------------------

@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings_api, "_ENV_PATH", tmp_path / ".env")
    app = FastAPI()
    app.include_router(settings_api.router)
    return TestClient(app)


def _form(**over):
    form = _base_values(EDGE_CODE="EDGE-ACM-T")
    form.update(over)
    return form


_FULL_ACM_FORM = {
    "EDGE_UPLINK_PROFILE": "acm",
    "EDGE_ACM_URL": "https://odoo.example.com",
    "EDGE_ACM_NAME": "Line 1 #A",
    "EDGE_ACM_CONTACT": "ops@example.com / +84 90 000",
    "EDGE_ACM_SERIAL_PREFIX": "PC190-",
    "EDGE_ACM_SOURCES_FILE": "/data/acm sources.json",
    "EDGE_ACM_COMMANDS": "true",
    "EDGE_ACM_CMD_SUPPRESS_S": "3.5",
    "EDGE_ACM_REPLAY_WINDOW_S": "60",
    "EDGE_ACM_MAX_NODES": "50",
    "EDGE_ACM_MAX_CHANNELS": "16",
    "EDGE_ACM_OUTBOX_MAX_ROWS": "1000",
}


def test_post_setup_saves_acm_form_hot_applies_all_but_url_and_profile(client, tmp_path):
    settings.acm_url = ""
    settings.uplink_profile = "pcm"

    resp = client.post("/setup", data=_form(**_FULL_ACM_FORM))

    assert resp.status_code == 200 and "Saved" in resp.text
    saved = dotenv_values(str(tmp_path / ".env"))
    for key, value in _FULL_ACM_FORM.items():
        assert saved[key] == value, key
    assert (settings.acm_name, settings.acm_contact, settings.acm_serial_prefix) == (
        "Line 1 #A", "ops@example.com / +84 90 000", "PC190-")
    assert settings.acm_sources_file == "/data/acm sources.json"
    assert settings.acm_commands is True
    assert settings.acm_cmd_suppress_s == 3.5
    assert (settings.acm_replay_window_s, settings.acm_max_nodes, settings.acm_max_channels,
            settings.acm_outbox_max_rows) == (60, 50, 16, 1000)
    # restart-required: ghi vào .env nhưng KHÔNG áp dụng trên process đang chạy
    assert settings.acm_url == ""
    assert settings.uplink_profile == "pcm"


def test_saved_acm_form_round_trips_through_current_values_and_the_rendered_page(client):
    assert client.post("/setup", data=_form(**_FULL_ACM_FORM)).status_code == 200

    current = settings_api._current_values()
    page = client.get("/setup").text

    for key, value in _FULL_ACM_FORM.items():
        assert current[key] == value, key
        m = re.search(r'id="%s" name="%s" value="([^"]*)"' % (key, key), page)
        assert m is not None, key
        assert html.unescape(m.group(1)) == value, key
    # nộp lại đúng những gì trang đang hiển thị -> vẫn hợp lệ (không mất/đổi giá trị)
    resubmit = {f["key"]: html.unescape(re.search(
        r'id="%s" name="%s" value="([^"]*)"' % (f["key"], f["key"]), page).group(1))
        for f in settings_api._FIELDS}
    assert client.post("/setup", data=resubmit).status_code == 200
    assert settings_api._current_values()["EDGE_ACM_NAME"] == "Line 1 #A"


def test_setup_page_shows_acm_group_and_restart_badge_only_on_url_and_profile(client):
    page = client.get("/setup").text

    assert "Odoo V2 uplink (profile acm)" in page
    badge = {key: bool(re.search(r'<label for="%s">[^<]*<span class="badge">' % key, page))
             for key in [f["key"] for f in settings_api._FIELDS if f["key"].startswith("EDGE_ACM_")]
             + ["EDGE_UPLINK_PROFILE"]}
    assert {k for k, v in badge.items() if v} == {"EDGE_ACM_URL", "EDGE_UPLINK_PROFILE"}


@pytest.mark.parametrize("over,bad_key", [
    ({"EDGE_UPLINK_PROFILE": "acm"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "acm", "EDGE_ACM_URL": "http://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_ACM_URL": "http://odoo.example.com"}, "EDGE_ACM_URL"),
    ({"EDGE_UPLINK_PROFILE": "bogus"}, "EDGE_UPLINK_PROFILE"),
    ({"EDGE_ACM_SERIAL_PREFIX": "A" * 17}, "EDGE_ACM_SERIAL_PREFIX"),
    ({"EDGE_ACM_NAME": "n" * 65}, "EDGE_ACM_NAME"),
    ({"EDGE_ACM_CONTACT": "c" * 129}, "EDGE_ACM_CONTACT"),
    ({"EDGE_ACM_MAX_NODES": "0"}, "EDGE_ACM_MAX_NODES"),
    ({"EDGE_ACM_MAX_CHANNELS": "x"}, "EDGE_ACM_MAX_CHANNELS"),
    ({"EDGE_ACM_REPLAY_WINDOW_S": "-1"}, "EDGE_ACM_REPLAY_WINDOW_S"),
    ({"EDGE_ACM_OUTBOX_MAX_ROWS": "-1"}, "EDGE_ACM_OUTBOX_MAX_ROWS"),
    ({"EDGE_ACM_CMD_SUPPRESS_S": "nan"}, "EDGE_ACM_CMD_SUPPRESS_S"),
    ({"EDGE_ACM_COMMANDS": "maybe"}, "EDGE_ACM_COMMANDS"),
])
def test_post_setup_400_writes_nothing_and_changes_no_setting(client, tmp_path, over, bad_key):
    env_path = tmp_path / ".env"
    before_name, before_nodes = settings.acm_name, settings.acm_max_nodes

    resp = client.post("/setup", data=_form(**over))

    assert resp.status_code == 400
    assert '<a href="#%s">' % bad_key in resp.text
    assert not env_path.exists()                      # không ghi gì xuống .env
    assert (settings.acm_name, settings.acm_max_nodes) == (before_name, before_nodes)


def test_post_setup_400_leaves_an_existing_env_file_byte_identical(client, tmp_path):
    env_path = tmp_path / ".env"
    env_path.write_text("EDGE_CODE=KEEP\nEDGE_ACM_NAME=old\n")
    before = env_path.read_bytes()

    resp = client.post("/setup", data=_form(EDGE_UPLINK_PROFILE="acm", EDGE_ACM_NAME="new"))

    assert resp.status_code == 400
    assert env_path.read_bytes() == before


def test_post_setup_blank_acm_fields_are_valid_and_reset_hot_settings_to_defaults(client):
    settings.acm_outbox_max_rows = 777
    settings.acm_commands = True
    settings.acm_cmd_suppress_s = 9.0

    resp = client.post("/setup", data=_form(EDGE_ACM_OUTBOX_MAX_ROWS="", EDGE_ACM_COMMANDS="",
                                            EDGE_ACM_CMD_SUPPRESS_S=""))

    assert resp.status_code == 200
    assert (settings.acm_outbox_max_rows, settings.acm_commands, settings.acm_cmd_suppress_s) == (
        1_000_000, False, 2.0)


# ======================================================================
# 6. .env.example <-> _FIELDS <-> Settings
# ======================================================================

def _env_example_acm_lines():
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    return text, re.findall(r"^(EDGE_ACM_[A-Z0-9_]+)=(.*)$", text, flags=re.M)


def _acm_field_rows():
    return {f["key"]: f for f in settings_api._FIELDS if f["key"].startswith("EDGE_ACM_")}


def test_env_example_has_every_acm_key_exactly_once_and_matches_fields_both_ways():
    text, pairs = _env_example_acm_lines()
    keys = [k for k, _ in pairs]

    assert len(keys) == len(set(keys)), "key trùng trong .env.example"
    assert set(keys) == set(_acm_field_rows())
    assert not re.search(r"^#\s*EDGE_ACM_[A-Z0-9_]+=", text, flags=re.M), "dòng ACM bị comment/trùng"
    assert len(keys) == 11


def test_env_example_acm_values_equal_the_field_defaults_and_validate():
    _, pairs = _env_example_acm_lines()
    rows = _acm_field_rows()

    for key, value in pairs:
        assert value.strip() == rows[key]["default"], key
    form = _base_values(**{k: v.strip() for k, v in pairs})
    assert settings_api._validate(form) == {}


def test_env_example_acm_values_applied_by_reload_give_the_documented_defaults(monkeypatch):
    _, pairs = _env_example_acm_lines()
    for key, attr, _d, _c, _g, sentinel in _HOT:
        setattr(config.settings, attr, sentinel)
    for key, value in pairs:
        monkeypatch.setenv(key, value.strip())

    config.settings.reload()

    assert {a: getattr(config.settings, a) for _k, a, *_ in _HOT} == {a: d for _k, a, d, *_ in _HOT}


def test_every_acm_field_row_has_a_settings_attribute_and_a_group():
    groups = {g[0] for g in settings_api._GROUPS}
    for key, row in _acm_field_rows().items():
        assert hasattr(config.settings, key[len("EDGE_"):].lower()), key
        assert row["group"] == "acm" and "acm" in groups
        assert row["label"] and row["hint"]


# ======================================================================
# 7. /healthz + AcmUplink
# ======================================================================

def _healthz(agent):
    from edge_collector.app import create_app
    app = create_app()
    app.state.agent = agent
    return TestClient(app).get("/healthz")


async def test_healthz_has_acm_key_only_under_acm_profile(tmp_path, monkeypatch):
    bodies = {}
    for i, profile in enumerate(("pcm", "smt", "acm")):
        (tmp_path / str(i)).mkdir()
        agent, _, _, _ = _make_agent(tmp_path / str(i), profile, monkeypatch)
        resp = _healthz(agent)
        assert resp.status_code == 200
        bodies[profile] = resp.json()
        await _close_agent(agent)

    assert "acm" not in bodies["pcm"] and "acm" not in bodies["smt"]
    assert set(bodies["acm"]) == set(bodies["pcm"]) | {"acm"}      # chỉ THÊM đúng một khóa
    assert bodies["acm"]["acm"] == {"state": "disabled"}           # acm_url rỗng


async def test_healthz_acm_state_follows_url_and_leaks_no_url_secret_or_contact(
        tmp_path, monkeypatch):
    agent, _, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    settings.acm_url = "https://secret-host.example/pcm/v2?token=TOPSECRET"
    settings.acm_name = "name-must-not-leak"
    settings.acm_contact = "contact-must-not-leak"
    settings.acm_sources_file = "/path-must-not-leak.json"

    resp = _healthz(agent)

    assert resp.json()["acm"] == {"state": "configured"}
    for needle in ("secret-host", "TOPSECRET", "name-must-not-leak", "contact-must-not-leak",
                   "path-must-not-leak", "https://"):
        assert needle not in resp.text, needle
    await _close_agent(agent)


@pytest.fixture
def no_network(monkeypatch):
    used = []

    def boom(name):
        def fail(*args, **kwargs):
            used.append(name)
            raise AssertionError("network used: %s" % name)
        return fail

    async def aboom(*args, **kwargs):
        used.append("asyncio.open_connection")
        raise AssertionError("network used: asyncio.open_connection")

    monkeypatch.setattr(httpx.AsyncClient, "send", boom("httpx.AsyncClient.send"))
    monkeypatch.setattr(httpx.Client, "send", boom("httpx.Client.send"))
    monkeypatch.setattr(socket.socket, "connect", boom("socket.connect"))
    monkeypatch.setattr(socket.socket, "connect_ex", boom("socket.connect_ex"))
    monkeypatch.setattr(socket, "create_connection", boom("socket.create_connection"))
    monkeypatch.setattr(socket, "getaddrinfo", boom("socket.getaddrinfo"))
    monkeypatch.setattr(asyncio, "open_connection", aboom)
    return used


async def test_acm_uplink_start_with_empty_url_uses_no_network_and_warns(
        tmp_path, no_network, caplog):
    settings.acm_url = ""
    up = AcmUplink(Store(tmp_path / "acm.db"))

    with caplog.at_level("WARNING", logger="edge.acm_uplink"):
        await up.start()
        await up.stop()

    assert no_network == []
    assert any("EDGE_ACM_URL" in r.getMessage() for r in caplog.records)
    assert up.status() == {"state": "disabled"}


async def test_acm_uplink_start_with_url_creates_identity_and_starts_the_enrolment_loop(
        tmp_path, monkeypatch):
    """Bước 7a+7b: có URL thì start() nạp/sinh khóa edge (lưu bền), dựng AcmClient và chạy vòng
    đăng ký. Test chỉ dùng MockTransport (guard mạng autouse bắt mọi socket thật)."""
    settings.acm_url = "https://odoo.example.com"
    # register() dựng `machine` (đọc /etc/machine-id, UDP connect để lấy IP LAN): vá để không
    # chạm đĩa/mạng thật - giống tests/test_acm_client.py.
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "mid-123")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "192.168.1.5")
    store = Store(tmp_path / "acm.db")
    seen = []

    def handler(request):
        seen.append(request.url.path)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {
            "status": "pending", "code": "", "name": "", "note": ""}})

    up = AcmUplink(store, client_factory=lambda: AcmClient(transport=httpx.MockTransport(handler)))

    await up.start()

    assert up.identity is not None and up.client is not None
    assert store.kv_get("acm_edge_key") == up.identity.key
    st = up.status()                                                  # từ bước 16a còn kèm số đếm
    assert (st["state"], st["enrol"]) == ("configured", "new")        # chưa kịp chạy bước nào
    for _ in range(50):
        if seen:
            break
        await asyncio.sleep(0.01)
    assert seen == ["/pcm/v2/edge/register"]
    await up.stop()
    assert up.client is None


async def test_edge_agent_acm_with_empty_url_start_stop_uses_no_network(
        tmp_path, monkeypatch, no_network):
    agent, _, odoo_calls, wire = _make_agent(tmp_path, "acm", monkeypatch, fake_loops=False)
    settings.acm_url = ""

    await agent.start()
    try:
        await asyncio.sleep(0.2)
    finally:
        await agent.stop()

    assert no_network == [] and odoo_calls == [] and wire == []
