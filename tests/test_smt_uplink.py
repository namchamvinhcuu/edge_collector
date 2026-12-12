# -*- coding: utf-8 -*-
"""Test edge_collector/smt_uplink.py (SmtUplink: enqueue_event, send_once,
heartbeat_once, pull_config_once, _config_loop) + nối dây profile smt trong
scheduler.EdgeAgent và /healthz (task smt-uplink-p1, hợp đồng chốt
2026-10-26 với session coasia-odoo - đây là guard cho hợp đồng HTTP liên
team).

KHÔNG gọi mạng thật: Odoo giả là httpx.MockTransport gắn vào
SmtClient._client (và OdooClient._client cho các test EdgeAgent, để chứng
minh profile smt không gọi /pcm/api/v1/*). Store là SQLite thật trong
tmp_path."""
import asyncio
import contextlib
import datetime
import hashlib
import hmac
import json
import logging
import math
import re
import time
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient

import edge_collector.smt_uplink as smt_uplink
from edge_collector.config import settings
from edge_collector.smt_client import SmtClient
from edge_collector.smt_uplink import (MAX_BATCH_EVENTS, MAX_REQUESTS_PER_ROUND, SmtUplink,
                                       TYPES_A, TYPES_B)
from edge_collector.store import Store

pytestmark = pytest.mark.anyio

SMT_KEY = "test-smt-key-0123456789"  # secret-allow: test fixture, không phải credential thật
ISO_MS_Z = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _smt_settings(monkeypatch):
    # conftest._restore_settings_singleton khôi phục settings sau mỗi test.
    settings.main_url = "https://odoo.test"
    settings.smt_key = SMT_KEY
    settings.smt_allow_http = False
    settings.edge_code = "EDGE-SMT-T"
    settings.smt_outbox_limit_mb = 2048
    # jitter = 0 cho các assert về giãn nhịp
    monkeypatch.setattr(smt_uplink.random, "uniform", lambda a, b: 0.0)


class FakeOdoo:
    """Odoo giả cho /smt/api/v1/*: kiểm chữ ký MỌI request, ghi lại từng
    request, trả lời /events bằng self.events_reply(ids, envelope)."""

    def __init__(self):
        self.calls = []            # (path, body dict, headers)
        self.events_reply = self.accept_all
        self.heartbeat_reply = lambda body: httpx.Response(200, json={"ok": True})
        self.config_reply = lambda body: httpx.Response(
            200, json={"ok": True, "config_rev": "r1", "lines": [], "defect_types": []})

    @staticmethod
    def accept_all(ids, env):
        return httpx.Response(200, json={
            "ok": True, "results": [{"event_id": i, "status": "accepted"} for i in ids]})

    def event_requests(self):
        return [[e["event_id"] for e in body["events"]]
                for path, body, _ in self.calls if path == smt_uplink.EVENTS_PATH]

    def handler(self, request):
        body = request.content
        h = request.headers
        msg = "POST\n%s\n%s\n%s\n%s" % (request.url.path, h["x-edge-ts"], h["x-edge-nonce"],
                                         hashlib.sha256(body).hexdigest())
        assert h["x-edge-sig"] == hmac.new(SMT_KEY.encode(), msg.encode(),
                                           hashlib.sha256).hexdigest(), "chữ ký sai"
        assert h["x-edge-code"] == settings.edge_code
        assert len(body) <= 1_000_000, "request vượt 1 MB của hợp đồng"
        data = json.loads(body)
        self.calls.append((request.url.path, data, dict(h)))
        if request.url.path == smt_uplink.EVENTS_PATH:
            return self.events_reply([e["event_id"] for e in data["events"]], data)
        if request.url.path == smt_uplink.HEARTBEAT_PATH:
            return self.heartbeat_reply(data)
        if request.url.path == smt_uplink.CONFIG_PATH:
            return self.config_reply(data)
        return httpx.Response(404, json={"ok": False, "error": "no route"})


@pytest.fixture
def odoo():
    return FakeOdoo()


def _attach(client: SmtClient, fake: FakeOdoo):
    client._client = httpx.AsyncClient(base_url=settings.main_url,
                                       transport=httpx.MockTransport(fake.handler))


@pytest.fixture
def up(tmp_path, odoo):
    # Fixture đồng bộ: AsyncClient gốc chưa mở kết nối nào, thay thẳng bằng
    # client MockTransport (MockTransport không giữ socket, không cần aclose).
    client = SmtClient()
    _attach(client, odoo)
    store = Store(tmp_path / "smt.db")
    store._cx.execute("PRAGMA synchronous=OFF")     # chỉ cho tốc độ test (500 lần commit)
    return SmtUplink(store, client)


def _enqueue(up, n, type_="board.completed", **data):
    return [up.enqueue_event(type_, "L1", "AOI", {"i": i, **data}) for i in range(n)]


def _pending(up):
    # đếm thẳng trên bảng (sự thật), không qua bộ đếm RAM của Store
    return up.store._cx.execute("SELECT COUNT(*) FROM smt_outbox").fetchone()[0]


def _outbox_ids(up):
    return [r[0] for r in up.store._cx.execute(
        "SELECT event_id FROM smt_outbox ORDER BY id").fetchall()]


def _backed_off(up):
    return up._backoff_until > time.monotonic()


# ======================================================================
# enqueue_event
# ======================================================================

def test_enqueue_unknown_type_raises_and_stores_nothing(up):
    with pytest.raises(ValueError):
        up.enqueue_event("board.exploded", "L1", "AOI", {})
    assert _pending(up) == 0


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_enqueue_non_finite_number_raises_and_stores_nothing(up, bad):
    """Fix-History 2026-10-07 (số không hữu hạn): json mặc định cho NaN/Infinity
    - outbox không được chứa event mà Odoo parse chặt sẽ từ chối."""
    with pytest.raises(ValueError):
        up.enqueue_event("metric.agg", "L1", "AOI", {"nested": {"v": [1.0, bad]}})
    assert _pending(up) == 0


def test_enqueue_event_json_shape(up):
    eid = up.enqueue_event("board.completed", "L1", "AOI", {"serial": "SN1", "ok": True},
                           ts=1_700_000_000.1234)

    payload = up.store._cx.execute("SELECT payload FROM smt_outbox").fetchone()[0]
    event = json.loads(payload)
    assert set(event) == {"event_id", "seq", "type", "ts", "line", "station", "data"}
    assert event["event_id"] == eid and uuid.UUID(eid).version == 4
    assert event["type"] == "board.completed"
    assert event["line"] == "L1" and event["station"] == "AOI"
    assert event["data"] == {"serial": "SN1", "ok": True}
    assert event["ts"] == "2023-11-14T22:13:20.123Z"
    assert isinstance(event["seq"], int)


def test_enqueue_seq_is_monotonic_and_ids_unique(up):
    ids = _enqueue(up, 5)

    seqs = [json.loads(p)["seq"] for (p,) in up.store._cx.execute(
        "SELECT payload FROM smt_outbox ORDER BY id").fetchall()]
    assert seqs == sorted(seqs) and len(set(seqs)) == 5
    assert seqs[-1] - seqs[0] == 4
    assert len(set(ids)) == 5


def test_enqueue_seq_survives_new_uplink_instance(up):
    _enqueue(up, 2)
    again = SmtUplink(up.store, up.client)

    eid = again.enqueue_event("counter", "L1", "AOI", {"n": 1})

    seqs = {json.loads(p)["event_id"]: json.loads(p)["seq"] for (p,) in up.store._cx.execute(
        "SELECT payload FROM smt_outbox").fetchall()}
    assert seqs[eid] == 3


def test_enqueue_default_ts_uses_odoo_clock_iso_utc_ms(up):
    up.client.clock_offset_s = 3600.0
    before = time.time() + 3600.0

    up.enqueue_event("alarm.raised", "L1", "AOI", {"code": "X"})

    ts = json.loads(up.store._cx.execute("SELECT payload FROM smt_outbox").fetchone()[0])["ts"]
    assert ISO_MS_Z.match(ts), ts
    parsed = datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()
    assert before - 0.01 <= parsed <= time.time() + 3600.0 + 0.01


def test_iso_utc_ms_truncates_to_milliseconds():
    assert smt_uplink.iso_utc_ms(0.9999) == "1970-01-01T00:00:00.999Z"
    assert smt_uplink.iso_utc_ms(86400.5) == "1970-01-02T00:00:00.500Z"


def test_type_sets_match_contract():
    assert TYPES_A == {"board.started", "board.completed", "station.state", "alarm.raised",
                       "alarm.cleared", "material.loaded", "material.unloaded"}
    assert TYPES_B == {"counter", "metric.agg"}


def test_outbox_full_drops_b_types_counts_and_persists_but_keeps_a(up):
    settings.smt_outbox_limit_mb = 1
    up.enqueue_event("board.completed", "L1", "AOI", {"blob": "x" * (1024 * 1024 + 10)})
    pending_before = _pending(up)

    dropped_counter = up.enqueue_event("counter", "L1", "AOI", {"n": 1})
    dropped_metric = up.enqueue_event("metric.agg", "L1", "AOI", {"avg": 1.5})
    kept = up.enqueue_event("alarm.raised", "L1", "AOI", {"code": "E1"})

    assert dropped_counter is None and dropped_metric is None
    assert kept is not None
    assert _pending(up) == pending_before + 1
    assert up.stats["dropped_b"] == 2
    assert up.store.kv_get("smt_dropped_b") == 2
    # bộ đếm sống qua restart (đọc lại từ kv)
    assert SmtUplink(up.store, up.client).stats["dropped_b"] == 2


def test_outbox_below_limit_accepts_b_types(up):
    settings.smt_outbox_limit_mb = 1

    eid = up.enqueue_event("counter", "L1", "AOI", {"n": 1})

    assert eid is not None and up.stats["dropped_b"] == 0


# ======================================================================
# enqueue_event - luật count/avg của metric.agg (smt-metric-agg-guard, D32)
# Odoo đưa metric.agg sai luật vào dead-letter và không gửi lại -> edge phải
# chặn ngay (ValueError), không ghi gì vào outbox.
# ======================================================================

_COUNT_MAX = 2 ** 31 - 1

METRIC_AGG_REJECT = [
    pytest.param({"count": 5}, id="count>0-avg-absent"),
    pytest.param({"count": 5, "avg": None}, id="count>0-avg-null"),
    pytest.param({"count": 1, "avg": "1.5"}, id="avg-string"),
    pytest.param({"count": 1, "avg": True}, id="avg-bool"),
    pytest.param({"count": 1, "avg": math.nan}, id="avg-nan"),
    pytest.param({"count": 1, "avg": math.inf}, id="avg-inf"),
    pytest.param({"count": 1, "avg": -math.inf}, id="avg-neg-inf"),
    pytest.param({"count": -1, "avg": 1.0}, id="count-negative"),
    pytest.param({"count": -1}, id="count-negative-no-avg"),
    pytest.param({"count": _COUNT_MAX + 1, "avg": 1.0}, id="count-over-int32"),
    pytest.param({"count": "5", "avg": 1.0}, id="count-string"),
    pytest.param({"count": True, "avg": 1.0}, id="count-bool-true"),
    pytest.param({"count": False}, id="count-bool-false"),
    pytest.param({"count": [1], "avg": 1.0}, id="count-list"),
    pytest.param({"count": math.nan, "avg": 1.0}, id="count-nan"),
    pytest.param({"count": math.inf, "avg": 1.0}, id="count-inf"),
]

METRIC_AGG_ACCEPT = [
    pytest.param({}, id="no-count-no-avg"),
    pytest.param({"count": None}, id="count-null"),
    pytest.param({"avg": 1.5}, id="avg-only"),
    pytest.param({"count": 0}, id="count-zero-no-avg"),
    pytest.param({"count": 0, "avg": None}, id="count-zero-avg-null"),
    pytest.param({"count": 3, "avg": 0}, id="avg-zero"),
    pytest.param({"count": 3, "avg": 0.0}, id="avg-zero-float"),
    pytest.param({"count": 3, "avg": -2.5}, id="avg-negative"),
    pytest.param({"count": 2.0, "avg": 1.25}, id="count-float"),
    pytest.param({"count": _COUNT_MAX, "avg": 1.0}, id="count-exactly-int32-max"),
]


def test_metric_agg_count_max_is_int32():
    assert smt_uplink.METRIC_AGG_COUNT_MAX == _COUNT_MAX == 2147483647


@pytest.mark.parametrize("data", METRIC_AGG_REJECT)
def test_metric_agg_rule_violation_raises_and_stores_nothing(up, data):
    pending_before = _pending(up)

    with pytest.raises(ValueError, match="metric.agg"):
        up.enqueue_event("metric.agg", "L1", "AOI", data)

    assert _pending(up) == pending_before == 0
    assert up.stats["dropped_b"] == 0


@pytest.mark.parametrize("data", METRIC_AGG_ACCEPT)
def test_metric_agg_valid_is_stored(up, data):
    eid = up.enqueue_event("metric.agg", "L1", "AOI", data)

    assert eid is not None and uuid.UUID(eid).version == 4
    assert _outbox_ids(up) == [eid]
    stored = json.loads(up.store._cx.execute("SELECT payload FROM smt_outbox").fetchone()[0])
    assert stored["type"] == "metric.agg" and stored["data"] == data


@pytest.mark.parametrize("data", METRIC_AGG_REJECT)
def test_metric_agg_rule_violation_raises_even_when_outbox_full(up, data):
    """Luồng B bỏ event khi outbox đầy (trả None) - metric.agg sai luật vẫn phải
    nổ ValueError, không được lẫn vào đường drop im lặng."""
    settings.smt_outbox_limit_mb = 1
    up.enqueue_event("board.completed", "L1", "AOI", {"blob": "x" * (1024 * 1024 + 10)})
    pending_before = _pending(up)

    with pytest.raises(ValueError, match="metric.agg"):
        up.enqueue_event("metric.agg", "L1", "AOI", data)

    assert _pending(up) == pending_before
    assert up.stats["dropped_b"] == 0
    assert up.store.kv_get("smt_dropped_b") is None


def test_metric_agg_valid_when_outbox_full_is_dropped_not_raised(up):
    settings.smt_outbox_limit_mb = 1
    up.enqueue_event("board.completed", "L1", "AOI", {"blob": "x" * (1024 * 1024 + 10)})
    pending_before = _pending(up)

    eid = up.enqueue_event("metric.agg", "L1", "AOI", {"count": 4, "avg": 2.0})

    assert eid is None
    assert _pending(up) == pending_before
    assert up.stats["dropped_b"] == 1


@pytest.mark.parametrize("type_", sorted((TYPES_A | TYPES_B) - {"metric.agg"}))
def test_metric_agg_rule_does_not_apply_to_other_types(up, type_):
    """count > 0 không có avg chỉ sai với metric.agg; counter/board.* giữ nguyên."""
    eid = up.enqueue_event(type_, "L1", "AOI", {"count": 5})
    eid2 = up.enqueue_event(type_, "L1", "AOI", {"count": -1, "avg": None})

    assert eid is not None and eid2 is not None
    assert _outbox_ids(up) == [eid, eid2]


# ======================================================================
# send_once - envelope + kết quả theo event_id
# ======================================================================

async def test_send_once_happy_path_envelope_and_outbox_cleared(up, odoo):
    ids = _enqueue(up, 3)
    stored = [p for (p,) in up.store._cx.execute(
        "SELECT payload FROM smt_outbox ORDER BY id").fetchall()]

    sent = await up.send_once()

    assert sent is True
    assert odoo.event_requests() == [ids]
    path, env, headers = odoo.calls[0]
    assert set(env) == {"edge_code", "sent_at", "events"}
    assert env["edge_code"] == "EDGE-SMT-T"
    assert ISO_MS_Z.match(env["sent_at"])
    assert env["events"] == [json.loads(p) for p in stored]
    assert _pending(up) == 0
    assert up.stats["accepted"] == 3 and up.stats["batches"] == 1
    assert up.stats["last_ok_ts"] is not None


async def test_send_once_empty_outbox_sends_nothing(up, odoo):
    assert await up.send_once() is False
    assert odoo.calls == []


async def test_send_once_matches_results_by_event_id_not_position(up, odoo):
    e0, e1, e2, e3 = _enqueue(up, 4)

    def reply(ids, env):
        return httpx.Response(200, json={"ok": True, "results": [
            {"event_id": e3, "status": "accepted"},
            "junk", None, 5, ["list"],
            {"event_id": str(uuid.uuid4()), "status": "accepted"},     # id lạ
            {"event_id": e1, "status": "duplicate"},
            {"event_id": e0, "status": "rejected", "error": "unknown line"},
        ]})
    odoo.events_reply = reply

    sent = await up.send_once()

    assert sent is True
    assert _outbox_ids(up) == [e2]                 # e2 không có trong results -> giữ
    assert (up.stats["accepted"], up.stats["duplicate"], up.stats["rejected"]) == (1, 1, 1)
    assert up.store.smt_quarantine_count() == 0


async def test_send_once_keeps_events_with_missing_or_unknown_status(up, odoo):
    e0, e1, e2 = _enqueue(up, 3)
    odoo.events_reply = lambda ids, env: httpx.Response(200, json={"ok": True, "results": [
        {"event_id": e0},
        {"event_id": e1, "status": "pending"},
        {"event_id": e2, "status": "accepted"},
    ]})

    await up.send_once()

    assert _outbox_ids(up) == [e0, e1]


async def test_send_once_all_results_unknown_returns_false(up, odoo):
    _enqueue(up, 2)
    odoo.events_reply = lambda ids, env: httpx.Response(200, json={"ok": True, "results": []})

    assert await up.send_once() is False
    assert _pending(up) == 2


# ======================================================================
# send_once - giới hạn batch
# ======================================================================

async def test_send_once_batch_capped_at_500_events(up, odoo):
    ids = _enqueue(up, MAX_BATCH_EVENTS + 1, type_="counter")

    await up.send_once()
    await up.send_once()

    assert MAX_BATCH_EVENTS == 500
    assert odoo.event_requests() == [ids[:500], ids[500:]]
    assert _pending(up) == 0


async def test_send_once_batches_respect_one_megabyte(up, odoo):
    # 3 x 340 KB = 1.02 MB > 1 MB: chỉ 2 event / request. FakeOdoo.handler
    # assert mọi body <= 1_000_000 byte (trần của hợp đồng, kể cả vỏ envelope).
    ids = _enqueue(up, 4, blob="x" * 340_000)

    while await up.send_once():
        pass

    sizes = [len(r) for r in odoo.event_requests()]
    assert sizes == [2, 2]
    assert sum(odoo.event_requests(), []) == ids
    assert _pending(up) == 0                       # FakeOdoo assert mỗi body <= 1_000_000


async def test_send_once_oversize_single_event_goes_alone_and_413_quarantines_it(up, odoo):
    small_a = up.enqueue_event("board.started", "L1", "AOI", {"i": 1})
    big = up.enqueue_event("board.completed", "L1", "AOI", {"blob": "x" * 1_100_000})
    small_b = up.enqueue_event("board.completed", "L1", "AOI", {"i": 2})
    seen = []

    inner = odoo.handler

    def handler(request):
        if len(request.content) > 1_000_000:
            seen.append("big")
            return httpx.Response(413, json={"ok": False, "error": "too large"})
        seen.append("ok")
        return inner(request)
    up.client._client = httpx.AsyncClient(base_url=settings.main_url,
                                          transport=httpx.MockTransport(handler))

    for _ in range(3):
        await up.send_once()

    assert seen == ["ok", "big", "ok"]             # event quá cỡ đi một mình
    assert odoo.event_requests() == [[small_a], [small_b]]
    assert _pending(up) == 0
    assert up.store.smt_quarantine_count() == 1
    q = up.store._cx.execute("SELECT event_id, reason FROM smt_quarantine").fetchone()
    assert q[0] == big and "413" in q[1]
    assert up.stats["quarantined"] == 1


# ======================================================================
# send_once - 400/413 chia đôi + cách ly
# ======================================================================

async def test_send_once_413_halves_until_accepted(up, odoo):
    ids = _enqueue(up, 8)
    odoo.events_reply = lambda got, env: (
        httpx.Response(413, json={"ok": False, "error": "too large"}) if len(got) > 2
        else FakeOdoo.accept_all(got, env))

    sent = await up.send_once()

    assert sent is True
    assert [len(r) for r in odoo.event_requests()] == [8, 4, 2, 2, 4, 2, 2]
    assert _pending(up) == 0 and up.store.smt_quarantine_count() == 0
    assert not _backed_off(up)


async def test_send_once_poison_400_event_is_quarantined_rest_accepted(up, odoo):
    """Smoke của main: 10 event, 1 event hỏng -> 7 request, 1 cách ly, 9 nhận."""
    ids = _enqueue(up, 10)
    poison = ids[6]
    odoo.events_reply = lambda got, env: (
        httpx.Response(400, json={"ok": False, "error": "bad envelope"}) if poison in got
        else FakeOdoo.accept_all(got, env))

    sent = await up.send_once()

    assert sent is True
    assert [len(r) for r in odoo.event_requests()] == [10, 5, 5, 2, 1, 1, 3]
    assert _pending(up) == 0
    assert up.stats["accepted"] == 9 and up.stats["quarantined"] == 1
    reason = up.store._cx.execute("SELECT event_id, reason FROM smt_quarantine").fetchall()
    assert reason == [(poison, "http 400: bad envelope")]


async def test_send_once_single_event_400_without_any_success_is_kept_with_backoff(up, odoo):
    """400 cho MỌI request trong vòng = lỗi hệ thống (vd Odoo hỏng parser) -
    không được cách ly sạch outbox."""
    (eid,) = _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(400, json={"ok": False, "error": "x"})

    sent = await up.send_once()

    assert sent is False
    assert _outbox_ids(up) == [eid]
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)
    assert "400" in up.stats["last_error"]


@pytest.mark.parametrize("unusable", [
    lambda: httpx.Response(200, json={"ok": True}),                    # thiếu results
    lambda: httpx.Response(200, json={"ok": False, "results": []}),
    lambda: httpx.Response(200, text="<html>portal login</html>"),     # HTML 200 (captive portal)
], ids=["ok-no-results", "ok-false-results", "html-200"])
async def test_send_once_unusable_200_sibling_does_not_license_quarantine_gap_o10(
        up, odoo, unusable):
    """Gap O10 (audit vòng 3): chỉ một 200 DÙNG ĐƯỢC (ok + results là list) mới
    là bằng chứng Odoo parse được envelope. 200 vô dụng ở request anh em không
    được biến 400 của event lẻ thành cách ly."""
    poison, good = _enqueue(up, 2)                 # poison đi trước để có lá 400
    odoo.events_reply = lambda got, env: (
        httpx.Response(400, json={"ok": False, "error": "bad"}) if poison in got
        else unusable())

    assert await up.send_once() is False

    assert odoo.event_requests() == [[poison, good], [poison], [good]]
    assert up.store.smt_quarantine_count() == 0
    assert _outbox_ids(up) == [poison, good]
    assert _backed_off(up)


async def test_send_once_systemic_400_small_batch_keeps_everything(up, odoo):
    ids = _enqueue(up, 4)
    odoo.events_reply = lambda got, env: httpx.Response(400, json={"ok": False, "error": "x"})

    assert await up.send_once() is False

    assert [len(r) for r in odoo.event_requests()] == [4, 2, 1, 1, 2, 1, 1]
    assert _outbox_ids(up) == ids
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)


async def test_send_once_small_single_event_413_without_success_kept_with_backoff(up, odoo):
    """Hợp đồng vòng 2: 413 cho 1 event NHỎ (<= MAX_BATCH_BYTES) mà không request
    nào trong vòng được 200 = lỗi hệ thống (proxy client_max_body_size, Odoo cấu
    hình sai) - giữ + giãn nhịp như 400, KHÔNG cách ly."""
    (eid,) = _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(413, json={"ok": False, "error": "big"})

    assert await up.send_once() is False

    assert _outbox_ids(up) == [eid]
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)
    assert "413" in up.stats["last_error"]


async def test_send_once_systemic_413_small_events_quarantines_nothing_regression_r2(up, odoo):
    """Regression (review vòng 2): proxy trả 413 cho MỌI request (event nhỏ) -
    trước đây chia đôi tới event lẻ rồi cách ly sạch outbox."""
    ids = _enqueue(up, 4)
    odoo.events_reply = lambda got, env: httpx.Response(413, json={"ok": False, "error": "x"})

    assert await up.send_once() is False

    assert [len(r) for r in odoo.event_requests()] == [4, 2, 1, 1, 2, 1, 1]
    assert _outbox_ids(up) == ids
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)


async def test_send_once_oversize_single_event_413_quarantined_without_any_200_regression_r2(
        up, odoo):
    """Event riêng nó > MAX_BATCH_BYTES: 413 là bằng chứng event hỏng, cách ly
    dù trong vòng không có request nào được 200."""
    big = up.enqueue_event("board.completed", "L1", "AOI",
                           {"blob": "x" * (smt_uplink.MAX_BATCH_BYTES + 10)})
    up.client._client = httpx.AsyncClient(
        base_url=settings.main_url, transport=httpx.MockTransport(
            lambda r: httpx.Response(413, json={"ok": False, "error": "too large"})))

    assert await up.send_once() is True

    assert _pending(up) == 0
    assert up.store._cx.execute("SELECT event_id FROM smt_quarantine").fetchall() == [(big,)]
    assert not _backed_off(up)


async def test_send_once_small_413_leaf_with_200_sibling_quarantined_regression_r2(up, odoo):
    good, poison = _enqueue(up, 2)
    odoo.events_reply = lambda got, env: (
        httpx.Response(413, json={"ok": False, "error": "too large"}) if poison in got
        else FakeOdoo.accept_all(got, env))

    assert await up.send_once() is True

    assert [len(r) for r in odoo.event_requests()] == [2, 1, 1]
    assert _pending(up) == 0
    assert up.store._cx.execute("SELECT event_id, reason FROM smt_quarantine").fetchall() == [
        (poison, "http 413: too large")]


async def test_send_once_systemic_400_stops_at_request_cap(up, odoo):
    _enqueue(up, MAX_BATCH_EVENTS, type_="counter")
    odoo.events_reply = lambda got, env: httpx.Response(400, json={"ok": False, "error": "x"})

    assert await up.send_once() is False

    assert len(odoo.event_requests()) == MAX_REQUESTS_PER_ROUND == 24
    assert _pending(up) == MAX_BATCH_EVENTS
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)


async def test_send_once_backoff_blocks_next_round(up, odoo):
    _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(503, json={"ok": False})
    await up.send_once()
    odoo.calls.clear()

    assert await up.send_once() is False
    assert odoo.calls == []


# ======================================================================
# send_once - 401 / 429 / 5xx / mạng
# ======================================================================

async def test_send_once_clock_skew_401_resends_once_with_corrected_ts(up, odoo):
    ids = _enqueue(up, 2)
    replies = []

    def reply(got, env):
        if not replies:
            replies.append(401)
            return httpx.Response(401, json={
                "ok": False, "error_code": "clock_skew", "error": "skew",
                "server_time_ms": int((time.time() + 120) * 1000)})
        replies.append(200)
        return FakeOdoo.accept_all(got, env)
    odoo.events_reply = reply

    sent = await up.send_once()

    assert sent is True
    assert odoo.event_requests() == [ids, ids]
    ts1, ts2 = (int(h["x-edge-ts"]) for _, _, h in odoo.calls)
    assert 118 <= ts2 - ts1 <= 122                 # request thứ 2 ký theo giờ Odoo
    assert _pending(up) == 0 and not _backed_off(up)


async def test_send_once_repeated_clock_skew_resends_exactly_once(up, odoo):
    ids = _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(401, json={
        "ok": False, "error_code": "clock_skew", "server_time_ms": int(time.time() * 1000)})

    assert await up.send_once() is False

    assert len(odoo.event_requests()) == 2
    assert _outbox_ids(up) == ids and _backed_off(up)


async def test_send_once_other_401_no_resend_backoff(up, odoo):
    ids = _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(
        401, json={"ok": False, "error_code": "bad_sig", "error": "bad sig"})

    assert await up.send_once() is False

    assert len(odoo.event_requests()) == 1
    assert _outbox_ids(up) == ids and _backed_off(up)
    assert "401" in up.stats["last_error"]


@pytest.mark.parametrize("headers,body", [
    ({"Retry-After": "17"}, {"ok": False}),
    ({}, {"ok": False, "retry_after": 17}),
])
async def test_send_once_429_backoff_at_least_retry_after(up, odoo, headers, body):
    ids = _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(429, json=body, headers=headers)

    assert await up.send_once() is False

    assert _outbox_ids(up) == ids
    assert up._backoff_until - time.monotonic() >= 16.9


def _net_error(request):
    raise httpx.ConnectError("down", request=request)


@pytest.mark.parametrize("reply", [
    lambda got, env: httpx.Response(503, json={"ok": False, "error": "maintenance"}),
    lambda got, env: httpx.Response(502, text="<html>bad gateway</html>"),
    lambda got, env: httpx.Response(200, json={"ok": True}),                     # thiếu results
    lambda got, env: httpx.Response(200, json={"ok": True, "results": {"a": 1}}),  # không phải list
    lambda got, env: httpx.Response(200, json={"ok": False, "results": []}),
    lambda got, env: httpx.Response(404, json={"ok": False, "error": "no route"}),
], ids=["503", "502-html", "200-no-results", "200-results-dict", "200-ok-false", "404"])
async def test_send_once_failure_keeps_batch_and_backs_off(up, odoo, reply):
    ids = _enqueue(up, 3)
    odoo.events_reply = reply

    assert await up.send_once() is False

    assert len(odoo.event_requests()) == 1
    assert _outbox_ids(up) == ids
    assert up.store.smt_quarantine_count() == 0
    assert _backed_off(up)


async def test_send_once_network_error_keeps_batch_and_backs_off(up):
    ids = _enqueue(up, 2)
    up.client._client = httpx.AsyncClient(base_url=settings.main_url,
                                          transport=httpx.MockTransport(_net_error))

    assert await up.send_once() is False

    assert _outbox_ids(up) == ids and _backed_off(up)


async def test_backoff_grows_exponentially_to_cap_and_clears_on_success(up, odoo):
    _enqueue(up, 1)
    odoo.events_reply = lambda got, env: httpx.Response(503, json={"ok": False})
    delays = []
    for _ in range(7):
        up._backoff_until = 0.0                    # giả lập thời gian trôi qua
        before = time.monotonic()
        await up.send_once()
        delays.append(round(up._backoff_until - before))

    assert delays == [1, 2, 4, 8, 16, 30, 30]

    odoo.events_reply = FakeOdoo.accept_all
    up._backoff_until = 0.0
    assert await up.send_once() is True
    assert up._backoff_delay == smt_uplink.BACKOFF_BASE_S
    assert up._backoff_until == 0.0


async def test_send_once_without_config_sends_nothing_and_reports(up, odoo):
    _enqueue(up, 1)
    settings.smt_key = ""

    assert await up.send_once() is False

    assert odoo.calls == []
    assert "EDGE_SMT_KEY" in up.stats["last_error"]


# ======================================================================
# heartbeat + config
# ======================================================================

async def test_heartbeat_body_fields(up, odoo):
    ids = _enqueue(up, 2)
    up.stats["dropped_b"] = 4
    settings.smt_outbox_limit_mb = 3
    stats = up.store.smt_outbox_stats()

    res = await up.heartbeat_once()

    assert res["ok"] is True
    path, body, _ = odoo.calls[-1]
    assert path == "/smt/api/v1/heartbeat"
    assert set(body) == {"sent_at", "version", "outbox_pending", "outbox_oldest_age_s",
                         "outbox_bytes", "outbox_limit_bytes", "dropped_b_count", "config_rev"}
    assert ISO_MS_Z.match(body["sent_at"])
    assert body["version"] == smt_uplink.PROTOCOL_VERSION
    assert body["outbox_pending"] == 2 == len(ids)
    assert body["outbox_bytes"] == stats["bytes"] > 0
    assert body["outbox_limit_bytes"] == 3 * 1024 * 1024
    assert body["dropped_b_count"] == 4
    assert body["config_rev"] is None
    assert isinstance(body["outbox_oldest_age_s"], (int, float))


@pytest.mark.parametrize("rev,due", [("r2", True), ("r1", False), (5, False), (None, False)])
async def test_heartbeat_config_rev_change_marks_config_due(up, odoo, rev, due):
    up.store.kv_set("smt_config", {"config_rev": "r1", "lines": []})
    up._config_due.clear()
    odoo.heartbeat_reply = lambda body: httpx.Response(200, json={"ok": True, "config_rev": rev})

    await up.heartbeat_once()

    assert odoo.calls[-1][1]["config_rev"] == "r1"
    assert up._config_due.is_set() is due


async def test_heartbeat_failure_does_not_mark_config_due(up, odoo):
    up._config_due.clear()
    odoo.heartbeat_reply = lambda body: httpx.Response(
        500, json={"ok": False, "config_rev": "r9"})

    res = await up.heartbeat_once()

    assert res["ok"] is False and not up._config_due.is_set()


async def test_pull_config_stores_dict_and_numeric_looking_rev_round_trips_as_string(up, odoo):
    """Fix-History 2026-10-02 (kv_get json.loads chuỗi giống số thành float):
    config_rev "1e5" phải đọc lại đúng chuỗi "1e5", không thành 100000.0 -
    nếu không, heartbeat sau sẽ luôn thấy rev 'khác' và kéo config mãi."""
    lines = [{"code": "L1", "name": "Line 1", "stations": [
        {"code": "AOI", "name": "AOI", "sequence": 1, "type": "aoi",
         "protocol": "cfx", "endpoint": "amqp://x"}]}]
    odoo.config_reply = lambda body: httpx.Response(200, json={
        "ok": True, "config_rev": "1e5", "server_time_ms": int(time.time() * 1000),
        "lines": lines, "defect_types": [{"code": "D1", "name": "Bridge", "station_type": "aoi"}]})

    assert await up.pull_config_once() is True

    assert odoo.calls[-1][0] == "/smt/api/v1/config"
    stored = up.store.kv_get("smt_config")
    assert stored == {"config_rev": "1e5", "lines": lines,
                      "defect_types": [{"code": "D1", "name": "Bridge", "station_type": "aoi"}]}
    assert up.config_rev == "1e5"
    up._config_due.clear()
    odoo.heartbeat_reply = lambda body: httpx.Response(200, json={"ok": True, "config_rev": "1e5"})
    await up.heartbeat_once()
    assert not up._config_due.is_set()


@pytest.mark.parametrize("reply", [
    {"ok": True, "lines": []},                        # thiếu config_rev
    {"ok": True, "config_rev": 7, "lines": []},       # config_rev không phải chuỗi
    {"ok": True, "config_rev": "r2"},                 # thiếu lines
    {"ok": True, "config_rev": "r2", "lines": {}},    # lines không phải list
], ids=["no-rev", "int-rev", "no-lines", "lines-dict"])
async def test_pull_config_rejects_malformed_response(up, odoo, reply):
    up.store.kv_set("smt_config", {"config_rev": "r1", "lines": []})
    odoo.config_reply = lambda body: httpx.Response(200, json=reply)

    assert await up.pull_config_once() is False
    assert up.config_rev == "r1"


async def test_pull_config_http_error_returns_false(up, odoo):
    odoo.config_reply = lambda body: httpx.Response(401, json={"ok": False, "error": "no_key"})

    assert await up.pull_config_once() is False
    assert up.config_rev is None


async def test_heartbeat_rev_change_triggers_config_pull_in_loop(up, odoo):
    settings.config_poll_interval_s = 3600
    up.store.kv_set("smt_config", {"config_rev": "r1", "lines": []})
    up._config_due.clear()
    odoo.heartbeat_reply = lambda body: httpx.Response(200, json={"ok": True, "config_rev": "r2"})
    odoo.config_reply = lambda body: httpx.Response(
        200, json={"ok": True, "config_rev": "r2", "lines": []})
    task = asyncio.create_task(up._config_loop())
    try:
        await asyncio.sleep(0.05)
        assert not any(p == smt_uplink.CONFIG_PATH for p, _, _ in odoo.calls)

        await up.heartbeat_once()
        deadline = time.monotonic() + 2.0
        while up.config_rev != "r2" and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert up.config_rev == "r2"
    assert [p for p, _, _ in odoo.calls].count(smt_uplink.CONFIG_PATH) == 1
    assert not up._config_due.is_set()


def test_status_exposes_counters_and_config_error(up):
    _enqueue(up, 2)
    settings.smt_key = ""

    st = up.status()

    assert st["outbox_pending"] == 2 and st["quarantine"] == 0
    assert st["config_error"] and "EDGE_SMT_KEY" in st["config_error"]


async def test_status_pending_and_bytes_fresh_right_after_each_change_regression_r2(up, odoo):
    """Regression (finding test-writer vòng 1): cache 5 s cũ chỉ cộng bytes khi
    enqueue -> status()/healthz báo outbox_pending=0 ngay sau khi enqueue."""
    def table():
        return up.store._cx.execute(
            "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM smt_outbox").fetchone()

    a, b, c = _enqueue(up, 3)
    st = up.status()
    assert (st["outbox_pending"], st["outbox_bytes"]) == table() and table()[0] == 3

    odoo.events_reply = lambda got, env: httpx.Response(200, json={"ok": True, "results": [
        {"event_id": a, "status": "accepted"}]})
    await up.send_once()
    st = up.status()
    assert (st["outbox_pending"], st["outbox_bytes"]) == table() and table()[0] == 2

    up.store.smt_quarantine_move(b, "test")
    st = up.status()
    assert (st["outbox_pending"], st["outbox_bytes"]) == table() and table()[0] == 1
    assert st["quarantine"] == 1


# ======================================================================
# scheduler.EdgeAgent - profile smt / pcm
# ======================================================================

_PCM_LOOPS = ("_hello_loop", "_config_loop", "_flush_loop", "_sender_loop",
              "_heartbeat_loop", "_print_loop", "_gc_loop")


def _make_agent(tmp_path, profile, monkeypatch):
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

    for name in _PCM_LOOPS:
        monkeypatch.setattr(agent, name, fake_loop(name))
    pcm_calls = []

    def pcm_handler(request):
        pcm_calls.append(request.url.path)
        return httpx.Response(503, json={"ok": False})

    agent.odoo._client = httpx.AsyncClient(base_url=settings.main_url,
                                           transport=httpx.MockTransport(pcm_handler))
    return agent, started, pcm_calls


async def test_edge_agent_profile_smt_starts_only_smt_loops(tmp_path, monkeypatch, odoo):
    agent, started, pcm_calls = _make_agent(tmp_path, "smt", monkeypatch)
    assert isinstance(agent.smt, SmtUplink)
    await agent.smt.client._client.aclose()
    _attach(agent.smt.client, odoo)

    await agent.start()
    try:
        await asyncio.sleep(0.1)
        assert started == ["_gc_loop"]
        assert len(agent._tasks) == 1
        assert len(agent.smt._tasks) == 3
        smt_paths = {p for p, _, _ in odoo.calls}
        assert smt_paths <= {smt_uplink.HEARTBEAT_PATH, smt_uplink.CONFIG_PATH}
        assert smt_uplink.CONFIG_PATH in smt_paths      # kéo config ngay lần đầu
    finally:
        await agent.stop()
    assert pcm_calls == []
    assert all(t.done() for t in agent.smt._tasks)


async def test_edge_agent_profile_pcm_unchanged(tmp_path, monkeypatch):
    agent, started, pcm_calls = _make_agent(tmp_path, "pcm", monkeypatch)
    assert agent.smt is None

    await agent.start()
    try:
        await asyncio.sleep(0.05)
        assert sorted(started) == sorted(_PCM_LOOPS)
    finally:
        await agent.stop()


async def test_edge_agent_invalid_profile_falls_back_to_pcm(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "coasia", monkeypatch)
    assert agent.smt is None
    await agent.odoo.aclose()


async def test_edge_agent_on_value_smt_keeps_history_not_pending(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "smt", monkeypatch)

    agent._on_value("SER1", "temp", 21.5, None, 0, time.time(), True)

    assert agent._pending == {}
    rows = agent.store.history_recent(limit=5)
    assert [(r["serial"], r["ch"], r["v"]) for r in rows] == [("SER1", "temp", 21.5)]
    assert agent.store.outbox_count() == 0
    await agent.smt.client.aclose()
    await agent.odoo.aclose()


async def test_forward_node_heartbeat_smt_does_not_call_pcm_odoo_regression_r2(
        tmp_path, monkeypatch):
    """Regression (review vòng 2): profile smt không được chuyển heartbeat node
    sang /pcm/api/v1/heartbeat (Odoo SMT không có route này; còn gửi kèm
    X-API-Key pcm cũ sang server khác)."""
    agent, _, pcm_calls = _make_agent(tmp_path, "smt", monkeypatch)

    res = await agent.forward_node_heartbeat("NODE1", {"fw": "1.0"})

    assert res["ok"] is False
    assert pcm_calls == []
    await agent.smt.client.aclose()
    await agent.odoo.aclose()


async def test_forward_node_heartbeat_pcm_still_forwarded(tmp_path, monkeypatch):
    agent, _, pcm_calls = _make_agent(tmp_path, "pcm", monkeypatch)

    res = await agent.forward_node_heartbeat("NODE1", {"fw": "1.0"})

    assert pcm_calls == ["/pcm/api/v1/heartbeat"]
    assert res["ok"] is False and res["status_code"] == 503     # phản hồi của transport giả
    await agent.odoo.aclose()


async def test_edge_agent_on_value_pcm_fills_pending(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)

    agent._on_value("SER1", "temp", 21.5, None, 0, 1000.0, True)

    assert agent._pending == {"SER1": [{"ch": "temp", "v": 21.5, "s": None, "q": 0,
                                        "stable": True, "ts": 1_000_000}]}
    await agent.odoo.aclose()


# ======================================================================
# /healthz - chỉ số đếm dưới khóa "smt"
# ======================================================================

def _healthz(agent):
    from edge_collector.app import create_app
    app = create_app()
    app.state.agent = agent        # không chạy lifespan (không dùng `with TestClient`)
    return TestClient(app).get("/healthz")


def test_healthz_smt_exposes_only_counter_keys(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "smt", monkeypatch)
    agent.smt.enqueue_event("board.completed", "L1", "AOI", {"i": 1})
    agent.smt.stats["last_error"] = "http 401: body-with-odoo-detail"
    settings.smt_key = ""            # config_error có nội dung

    resp = _healthz(agent)

    assert resp.status_code == 200
    smt = resp.json()["smt"]
    assert set(smt) == {"outbox_pending", "outbox_bytes", "outbox_oldest_age_s",
                        "quarantine", "dropped_b", "last_ok_ts"}
    assert smt["outbox_pending"] == 1 and smt["quarantine"] == 0
    assert "body-with-odoo-detail" not in resp.text
    assert "EDGE_SMT_KEY" not in resp.text


_ERROR_REPLIES = {
    "401": lambda: httpx.Response(401, json={"ok": False, "error_code": "bad_sig",
                                             "error": "signature mismatch"}),
    "400": lambda: httpx.Response(400, json={"ok": False, "error": "bad envelope"}),
    "500": lambda: httpx.Response(500, text="<html>Internal Server Error</html>"),
}


@pytest.mark.parametrize("kind", ["401", "400", "500", "network"])
async def test_smt_key_never_logged_on_send_heartbeat_config_failures(up, odoo, caplog, kind):
    """Gap audit vòng 3: EDGE_SMT_KEY không bao giờ xuất hiện trong log (mọi
    logger, mức DEBUG) ở cả 3 đường gửi khi Odoo lỗi / mất mạng."""
    caplog.set_level(logging.DEBUG)
    _enqueue(up, 2)
    if kind == "network":
        up.client._client = httpx.AsyncClient(base_url=settings.main_url,
                                              transport=httpx.MockTransport(_net_error))
    else:
        reply = _ERROR_REPLIES[kind]
        odoo.events_reply = lambda got, env: reply()
        odoo.heartbeat_reply = lambda body: reply()
        odoo.config_reply = lambda body: reply()

    await up.send_once()
    await up.heartbeat_once()
    await up.pull_config_once()

    assert caplog.records, "không có log nào - test sẽ trở thành vô nghĩa"
    assert any(r.name.startswith("edge.smt") for r in caplog.records)
    assert SMT_KEY not in caplog.text
    for r in caplog.records:
        assert SMT_KEY not in r.getMessage()
    assert SMT_KEY not in repr(up.status())


def test_smt_key_not_in_healthz(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "smt", monkeypatch)
    agent.smt.stats["last_error"] = "http 401: bad_sig"

    resp = _healthz(agent)

    assert resp.status_code == 200 and resp.json()["smt"] is not None
    assert SMT_KEY not in resp.text


def test_healthz_pcm_profile_smt_is_null(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)

    resp = _healthz(agent)

    assert resp.status_code == 200 and resp.json()["smt"] is None


# ----------------------------------------------------------------------
# /healthz - khóa MỚI của acm-edge-upgrade step 3 (additive: khóa cũ giữ nguyên)
# ----------------------------------------------------------------------

_HEALTHZ_OLD_KEYS = {"ok": bool, "config_rev": int, "outbox": int, "sources": list,
                     "mqtt_consumer": dict, "smt": (dict, type(None))}
_HEALTHZ_NEW_KEYS = {"outbox_dropped", "outbox_oldest_age_s", "last_odoo_ok_ts"}
_MQTT_CONSUMER_KEYS = {"connected", "messages", "items", "forwarded", "bad", "last_ts",
                       "cmd_sent", "cmd_acked", "ts_dropped"}


def test_healthz_keeps_every_old_key_with_same_type_and_adds_three_new(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)

    body = _healthz(agent).json()

    assert set(body) == set(_HEALTHZ_OLD_KEYS) | _HEALTHZ_NEW_KEYS
    for key, typ in _HEALTHZ_OLD_KEYS.items():
        assert isinstance(body[key], typ), key
    assert body["ok"] is True
    assert set(body["mqtt_consumer"]) == _MQTT_CONSUMER_KEYS
    assert body["outbox"] == 0 and body["outbox_dropped"] == 0
    assert body["outbox_oldest_age_s"] is None
    assert body["last_odoo_ok_ts"] is None            # chưa từng nói chuyện với Odoo


def test_healthz_new_keys_reflect_capped_outbox_and_last_odoo_ok(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)
    for seq in range(5):
        agent.store.outbox_push("S1", "boot", seq, {"i": seq}, max_rows=2)
    agent.odoo.last_ok_ts = 1234.5

    body = _healthz(agent).json()

    assert body["outbox"] == 2
    assert body["outbox_dropped"] == 3
    assert isinstance(body["outbox_oldest_age_s"], float) and 0.0 <= body["outbox_oldest_age_s"] < 10.0
    assert body["last_odoo_ok_ts"] == 1234.5


def test_healthz_last_odoo_ok_ts_null_for_smt_profile_agent(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "smt", monkeypatch)

    body = _healthz(agent).json()

    assert body["last_odoo_ok_ts"] is None
    assert body["outbox_dropped"] == 0 and body["outbox_oldest_age_s"] is None
    assert isinstance(body["smt"], dict)


def test_healthz_exposes_no_odoo_error_text_after_failed_and_successful_calls(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)
    state = {"reply": lambda: httpx.Response(500, json={"ok": False,
                                                        "error": "ODOO-SECRET-ERROR-TEXT-500"})}
    agent.odoo._client = httpx.AsyncClient(
        base_url=settings.main_url,
        transport=httpx.MockTransport(lambda request: state["reply"]()))

    asyncio.run(agent.odoo._post("/pcm/api/v1/edge/hello", {}))          # 500
    failed = _healthz(agent)
    assert failed.json()["last_odoo_ok_ts"] is None
    assert "ODOO-SECRET-ERROR-TEXT-500" not in failed.text

    def _refuse():
        raise httpx.ConnectError("CONNECT-ERROR-DETAIL-10.9.8.7")
    state["reply"] = _refuse
    asyncio.run(agent.odoo._get("/pcm/api/v1/edge/config"))               # mất kết nối
    refused = _healthz(agent)
    assert refused.json()["last_odoo_ok_ts"] is None
    assert "CONNECT-ERROR-DETAIL" not in refused.text and "10.9.8.7" not in refused.text

    state["reply"] = lambda: httpx.Response(200, json={"ok": True, "note": "ODOO-BODY-200"})
    asyncio.run(agent.odoo._post("/pcm/api/v1/edge/hello", {}))           # 2xx
    good = _healthz(agent)
    assert isinstance(good.json()["last_odoo_ok_ts"], float)
    assert "ODOO-BODY-200" not in good.text and "ODOO-SECRET-ERROR-TEXT-500" not in good.text
