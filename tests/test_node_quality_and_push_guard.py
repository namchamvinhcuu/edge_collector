# -*- coding: utf-8 -*-
"""Step 16d (plan acm-edge-upgrade): hardening of the node intake.

  1. `q` as text (Android gateway sends "ok"): node_api.parse_quality / warn_unusable_quality,
     /node/v1/measurements and MqttConsumer._handle skip the unusable ITEM instead of a 500.
  2. Profile acm refuses pushes into a serial owned by a driver source:
     SourceManager.driver_owns_serial + EdgeAgent.push_node_reading -> False.

No real network, no real device: the real EdgeAgent runs on a tmp SQLite; the only driver kind
started for real is `sim` (SourceManager-level tests, stopped with shutdown()); agent-level tests
declare a source of an unknown kind (`bogus`) so its driver never starts and never emits, which
is also the "driver failed to start" case the ownership rule must survive."""
import json
import math
import time
import types

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.node_api as node_api
import edge_collector.quality as quality_mod
from edge_collector import acm_rows
from edge_collector.config import settings
from edge_collector.manager import SourceManager
from edge_collector.mqtt_consumer import MqttConsumer
from edge_collector.node_api import parse_quality, warn_unusable_quality
from edge_collector.scheduler import EdgeAgent

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _fresh_q_warning_throttle(monkeypatch):
    """`_unusable_q_logged_at` is module state shared by the whole pytest process. It lives in
    quality.py since step 16e (moved out of node_api so the agent path needs no fastapi)."""
    monkeypatch.setattr(quality_mod, "_unusable_q_logged_at", float("-inf"))


# ======================================================================
# 1. parse_quality
# ======================================================================

_BIG_DIGITS = "9" * 5000        # int() refuses > 4300 digits with ValueError


@pytest.mark.parametrize("raw,expected", [
    (None, 0), ("", 0), (0, 0), (1, 1), (2, 2), (8, 8), (True, 1), (False, 0),
    ("2", 2), (" 3 ", 3), ("0", 0), (1.9, 1), (0.0, 0), (-1, -1), ("-1", -1),
    ([], 0), ({}, 0),                                   # falsy -> 0, same as the legacy reading
    (" OK ", 0), ("ok", 0), ("OK", 0), ("Stale", 1), ("stale", 1), ("bad", 2), ("BAD", 2),
    ("sim", 8), ("Sim", 8), ("ok\n", 0), ("\tbad\r\n", 2),
    # int32 boundaries (round 2): both edges are inclusive
    (2 ** 31 - 1, 2 ** 31 - 1), (-2 ** 31, -2 ** 31), (str(2 ** 31 - 1), 2 ** 31 - 1),
    (str(-2 ** 31), -2 ** 31), (" 2147483647 ", 2 ** 31 - 1),
])
def test_parse_quality_accepts_legacy_numbers_and_the_four_names(raw, expected):
    got = parse_quality(raw)

    assert got == expected and type(got) is int


@pytest.mark.parametrize("raw", [
    "nope", "okay", "o k", "0x10", "1.5", "ok bad", "none", "null", "nan", "inf", "ök",
    float("nan"), float("inf"), float("-inf"),
    [1], ["ok"], {"a": 1}, b"ok",
    _BIG_DIGITS,
])
def test_parse_quality_returns_none_for_what_cannot_be_read(raw):
    assert parse_quality(raw) is None


@pytest.mark.parametrize("raw", [
    # round 2: a numeric q outside int32 is rubbish (it used to break the history write), skipped
    2 ** 31, -2 ** 31 - 1, "2147483648", "-2147483649", " 2147483648 ", 10 ** 20, 10 ** 30,
    str(10 ** 20), str(10 ** 30), 1e30, -1e30, 2.0 ** 31, 2 ** 63, 2 ** 64,
])
def test_parse_quality_numeric_outside_int32_is_none(raw):
    assert parse_quality(raw) is None


@pytest.mark.parametrize("raw", [None, "", 0, 1, 2, 8, True, False, "2", " 7 ", 1.9, -3, "12",
                                 str(2 ** 31 - 1), 2 ** 31 - 1, -2 ** 31, 0.5, 255])
def test_parse_quality_equals_the_legacy_int_q_or_0_wherever_that_worked(raw):
    """Backward compatibility: everything the old `int(q or 0)` accepted keeps its value (within
    int32, the only new restriction)."""
    assert parse_quality(raw) == int(raw or 0)


def test_quality_names_are_the_exact_inverse_of_acm_rows_quality():
    assert node_api._QUALITY_NAMES == {name: code for code, name in acm_rows.QUALITY.items()}
    assert len(node_api._QUALITY_NAMES) == len(acm_rows.QUALITY)


def test_quality_module_is_the_single_source_and_node_api_reexports_it():
    from edge_collector import quality
    assert node_api.parse_quality is quality.parse_quality
    assert node_api._QUALITY_NAMES is quality.QUALITY_NAMES
    assert (quality.Q_MIN, quality.Q_MAX) == (-2 ** 31, 2 ** 31 - 1)


# ======================================================================
# 2. warn_unusable_quality throttle
# ======================================================================

def _clock(monkeypatch, start):
    """quality.time replaced by a namespace: patching time.monotonic itself would also move
    the asyncio/anyio clock."""
    now = [start]
    monkeypatch.setattr(quality_mod, "time", types.SimpleNamespace(
        monotonic=lambda: now[0], time=time.time))
    return now


def _warns(caplog):
    return [r for r in caplog.records if r.name == "edge.node_api" and r.levelname == "WARNING"]


def test_warning_is_throttled_to_one_per_60s_and_logs_again_afterwards(monkeypatch, caplog):
    now = _clock(monkeypatch, 1000.0)
    caplog.set_level("WARNING", logger="edge.node_api")

    warn_unusable_quality("NODE1", 3)
    now[0] = 1059.9
    warn_unusable_quality("NODE1", 5)
    now[0] = 1060.0
    warn_unusable_quality("NODE1", 7)

    texts = [r.getMessage() for r in _warns(caplog)]
    assert len(texts) == 2
    assert "NODE1" in texts[0] and "3" in texts[0]
    assert "NODE1" in texts[1] and "7" in texts[1]


def test_warning_throttle_is_process_wide_not_per_serial(monkeypatch, caplog):
    """A hostile client picks the serial, so a per-serial key would not bound the log."""
    now = _clock(monkeypatch, 5000.0)
    caplog.set_level("WARNING", logger="edge.node_api")

    for i in range(50):
        now[0] += 0.5
        warn_unusable_quality("NODE-%d" % i, 1)

    assert len(_warns(caplog)) == 1


def test_warning_text_names_the_cause_and_carries_no_payload_value(monkeypatch, caplog):
    _clock(monkeypatch, 1.0)
    caplog.set_level("WARNING", logger="edge.node_api")

    warn_unusable_quality("NODE1", 2)

    text = _warns(caplog)[0].getMessage()
    assert "ok|stale|bad|sim" in text and "int32" in text


def test_warning_logs_the_serial_with_repr_so_control_chars_cannot_forge_log_lines(
        monkeypatch, caplog):
    _clock(monkeypatch, 1.0)
    caplog.set_level("WARNING", logger="edge.node_api")

    warn_unusable_quality("NODE1\nFAKE 2026 ERROR forged line\r\x1b[31m", 2)

    text = _warns(caplog)[0].getMessage()
    assert "\n" not in text and "\r" not in text and "\x1b" not in text
    assert "NODE1" in text and "\\n" in text


# ======================================================================
# 3. /node/v1/measurements (fake agent, minimal app)
# ======================================================================

SERIAL = "NODE1"


class _FakeManager:
    def cached_node_api_key(self, serial):
        return None                      # unknown serial passes (see node_api._auth)

    def touch_node(self, serial):
        pass


class _RecAgent:
    """Records every push; `refuse` = serials answered with False; `ret` = reply otherwise."""

    def __init__(self, refuse=(), ret=True):
        self.pushed = []
        self.refuse = set(refuse)
        self.ret = ret

    def push_node_reading(self, serial, ch, v, s, q, ts, stable):
        self.pushed.append((serial, ch, v, s, q, ts, stable))
        return False if serial in self.refuse else self.ret


def _client(agent, manager=None):
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = manager or _FakeManager()
    app.state.agent = agent
    return TestClient(app, raise_server_exceptions=False)


def _post_items(client, items, serial=SERIAL):
    return client.post("/node/v1/measurements", headers={"X-Device-Serial": serial},
                       content=json.dumps({"items": items}, allow_nan=True),
                       )


def test_measurements_mixed_batch_is_200_accepts_usable_items_and_pushes_int_q(caplog):
    agent = _RecAgent()
    items = [
        {"ch": "a", "v": 1.0, "q": 2},               # numeric
        {"ch": "b", "v": 2.0, "q": "ok"},            # text (the Android gateway)
        {"ch": "c", "v": 3.0, "q": "nonsense"},      # garbage -> skipped
        {"ch": "d", "v": 4.0},                       # missing q -> 0
        {"ch": "e", "v": 5.0, "q": " BAD "},         # text, odd case/spaces
        {"ch": "f", "v": 6.0, "q": None},            # null -> 0
        {"ch": "g", "v": 7.0, "q": ["x"]},           # non-empty list -> skipped
        {"ch": "h", "v": 8.0, "q": "stale"},
        {"ch": "i", "v": 9.0, "q": "1"},             # numeric string (legacy)
        {"ch": "j", "v": 10.0, "q": True},           # bool (legacy)
    ]
    caplog.set_level("WARNING", logger="edge.node_api")

    resp = _post_items(_client(agent), items)

    assert resp.status_code == 200
    assert resp.json() == {"ok": True, "accepted": 8}
    assert [(p[1], p[4]) for p in agent.pushed] == [
        ("a", 2), ("b", 0), ("d", 0), ("e", 2), ("f", 0), ("h", 1), ("i", 1), ("j", 1)]
    assert all(type(p[4]) is int for p in agent.pushed)
    assert len(_warns(caplog)) == 1                  # one aggregated warning for the 2 skipped
    assert "2" in _warns(caplog)[0].getMessage()


def test_measurements_all_garbage_q_is_200_accepted_zero_and_pushes_nothing():
    agent = _RecAgent()

    resp = _post_items(_client(agent), [{"ch": "a", "v": 1, "q": "zzz"},
                                        {"ch": "b", "v": 2, "q": {"k": 1}}])

    assert resp.status_code == 200 and resp.json() == {"ok": True, "accepted": 0}
    assert agent.pushed == []


def test_measurements_nan_inf_and_huge_digit_q_do_not_500():
    """`NaN`/`Infinity` are accepted by Python's JSON parser; they used to raise ValueError /
    OverflowError out of int()."""
    agent = _RecAgent()
    body = (b'{"items": [{"ch": "a", "v": 1, "q": NaN}, {"ch": "b", "v": 2, "q": Infinity},'
            b' {"ch": "c", "v": 3, "q": -Infinity}, {"ch": "d", "v": 4, "q": "' +
            _BIG_DIGITS.encode() + b'"}, {"ch": "e", "v": 5, "q": 0}]}')

    resp = _client(agent).post("/node/v1/measurements", headers={"X-Device-Serial": SERIAL},
                               content=body)

    assert resp.status_code == 200 and resp.json() == {"ok": True, "accepted": 1}
    assert [(p[1], p[4]) for p in agent.pushed] == [("e", 0)]


def test_measurements_two_bad_requests_within_60s_log_one_warning(caplog):
    agent = _RecAgent()
    client = _client(agent)
    caplog.set_level("WARNING", logger="edge.node_api")

    for _ in range(3):
        _post_items(client, [{"ch": "a", "v": 1, "q": "zzz"}, {"ch": "b", "v": 1, "q": "yyy"}])

    assert len(_warns(caplog)) == 1


def test_measurements_all_numeric_batch_logs_no_quality_warning(caplog):
    caplog.set_level("WARNING", logger="edge.node_api")

    _post_items(_client(_RecAgent()), [{"ch": "a", "v": 1, "q": 0}, {"ch": "b", "v": 2}])

    assert _warns(caplog) == []


def test_measurements_a_false_from_push_is_not_accepted_but_none_and_true_are():
    """False = refused (guard); None = a legacy agent/fake that returns nothing -> accepted."""
    items = [{"ch": "a", "v": 1}, {"ch": "b", "v": 2}]

    refused = _post_items(_client(_RecAgent(refuse={SERIAL})), items).json()
    legacy_none = _post_items(_client(_RecAgent(ret=None)), items).json()
    accepted = _post_items(_client(_RecAgent(ret=True)), items).json()

    assert refused == {"ok": True, "accepted": 0}
    assert legacy_none == {"ok": True, "accepted": 2}
    assert accepted == {"ok": True, "accepted": 2}


def test_measurements_non_list_items_and_bad_item_shapes_keep_their_old_behaviour():
    agent = _RecAgent()
    client = _client(agent)

    not_list = client.post("/node/v1/measurements", headers={"X-Device-Serial": SERIAL},
                           json={"items": "x"})
    shapes = _post_items(client, ["str", 5, None, {"v": 1}, {"ch": "", "v": 1}, {"ch": "ok", "v": 1}])

    assert not_list.status_code == 200 and not_list.json()["ok"] is False
    assert shapes.json() == {"ok": True, "accepted": 1}
    assert [p[1] for p in agent.pushed] == ["ok"]


# ======================================================================
# 4. MqttConsumer._handle forward path (fake agent)
# ======================================================================

class _FakeMgr:
    def __init__(self):
        self.touched = []

    def touch_node(self, serial):
        self.touched.append(serial)

    def cached_node_api_key(self, serial):
        return None


class _FakeMqttAgent(_RecAgent):
    def __init__(self, **kw):
        super().__init__(**kw)
        self.manager = _FakeMgr()


def _meas(consumer, items, serial="NODE1"):
    consumer._handle("fms/%s/meas" % serial, json.dumps({"items": items}).encode())


def test_consumer_forward_mixed_batch_pushes_int_q_counts_forwarded_and_skips_unusable(
        monkeypatch, caplog):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _FakeMqttAgent()
    consumer = MqttConsumer(agent)
    caplog.set_level("WARNING", logger="edge.node_api")

    _meas(consumer, [{"ch": "a", "v": 1, "q": 2}, {"ch": "b", "v": 2, "q": "ok"},
                     {"ch": "c", "v": 3, "q": "garbage"}, {"ch": "d", "v": 4},
                     {"ch": "e", "v": 5, "q": "SIM"}])

    assert [(p[1], p[4]) for p in agent.pushed] == [("a", 2), ("b", 0), ("d", 0), ("e", 8)]
    assert all(type(p[4]) is int for p in agent.pushed)
    assert consumer.stats["forwarded"] == 4
    assert consumer.stats["messages"] == 1 and consumer.stats["bad"] == 0
    assert len(_warns(caplog)) == 1


def test_consumer_does_not_count_a_refused_push_into_forwarded(monkeypatch):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _FakeMqttAgent(refuse={"NODE1"})
    consumer = MqttConsumer(agent)

    _meas(consumer, [{"ch": "a", "v": 1}, {"ch": "b", "v": 2}])

    assert len(agent.pushed) == 2                 # offered to the agent...
    assert consumer.stats["forwarded"] == 0       # ...but not counted: the edge refused


def test_consumer_legacy_none_return_still_counts_as_forwarded(monkeypatch):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    consumer = MqttConsumer(_FakeMqttAgent(ret=None))

    _meas(consumer, [{"ch": "a", "v": 1}])

    assert consumer.stats["forwarded"] == 1


def test_consumer_forward_off_neither_pushes_nor_parses_q_nor_warns(monkeypatch, caplog):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", False)
    agent = _FakeMqttAgent()
    consumer = MqttConsumer(agent)
    caplog.set_level("WARNING", logger="edge.node_api")

    _meas(consumer, [{"ch": "a", "v": 1, "q": "garbage"}])

    assert agent.pushed == [] and consumer.stats["forwarded"] == 0
    assert _warns(caplog) == []


# ======================================================================
# 5. SourceManager.driver_owns_serial
# ======================================================================

def _cfg(sources, devices):
    return {"config_version": 1, "sources": sources, "devices": devices}


def _dev(serial, *channels):
    return {"serial": serial, "channels": [{"code": c, "source": s} for c, s in channels]}


async def test_driver_owns_serial_true_for_a_driver_source_channel_false_otherwise():
    mgr = SourceManager(lambda *a: None)
    cfg = _cfg(
        [{"code": "S-SIM", "kind": "sim", "config_rev": 1},
         {"code": "S-HTTP", "kind": "http_node", "config_rev": 1},
         {"code": "S-EDGE", "kind": "edge", "config_rev": 1}],
        [_dev("DRV", ("c1", "S-SIM")), _dev("HTTPN", ("c1", "S-HTTP")),
         _dev("EDGEN", ("c1", "S-EDGE")), _dev("NOSRC", ("c1", None))])
    try:
        await mgr.apply_config(cfg)

        assert mgr.driver_owns_serial("DRV") is True
        assert mgr.driver_owns_serial("HTTPN") is False
        assert mgr.driver_owns_serial("EDGEN") is False
        assert mgr.driver_owns_serial("NOSRC") is False
        assert mgr.driver_owns_serial("UNKNOWN") is False
    finally:
        await mgr.shutdown()


async def test_driver_owns_serial_stays_true_when_the_driver_failed_to_start():
    mgr = SourceManager(lambda *a: None)
    await mgr.apply_config(_cfg([{"code": "S-BAD", "kind": "bogus", "config_rev": 1}],
                                [_dev("DRV", ("c1", "S-BAD"))]))

    assert mgr.running_codes() == set()                 # the driver really did not start
    assert mgr.driver_owns_serial("DRV") is True


async def test_driver_owns_serial_follows_the_latest_config_the_set_is_replaced():
    mgr = SourceManager(lambda *a: None)
    sim = {"code": "S-SIM", "kind": "sim", "config_rev": 1}
    try:
        await mgr.apply_config(_cfg([sim], [_dev("DRV", ("c1", "S-SIM"))]))
        assert mgr.driver_owns_serial("DRV") is True

        await mgr.apply_config(_cfg([sim], [_dev("OTHER", ("c1", "S-SIM"))]))
        assert mgr.driver_owns_serial("DRV") is False and mgr.driver_owns_serial("OTHER") is True

        await mgr.apply_config(_cfg([], []))             # the driver is removed altogether
        assert mgr.driver_owns_serial("OTHER") is False
        assert mgr.running_codes() == set()
    finally:
        await mgr.shutdown()


async def test_driver_owns_serial_a_source_changing_to_http_node_releases_the_serial():
    mgr = SourceManager(lambda *a: None)
    try:
        await mgr.apply_config(_cfg([{"code": "S1", "kind": "sim", "config_rev": 1}],
                                    [_dev("DRV", ("c1", "S1"))]))
        await mgr.apply_config(_cfg([{"code": "S1", "kind": "http_node", "config_rev": 2}],
                                    [_dev("DRV", ("c1", "S1"))]))

        assert mgr.driver_owns_serial("DRV") is False
    finally:
        await mgr.shutdown()


async def test_driver_owns_serial_mixed_device_driver_and_http_node_channels_is_owned():
    """Characterisation: ONE driver channel is enough to own the whole serial, so a device
    that also declares an http_node channel is blocked for pushes too (reviewer question)."""
    mgr = SourceManager(lambda *a: None)
    try:
        await mgr.apply_config(_cfg(
            [{"code": "S-SIM", "kind": "sim", "config_rev": 1},
             {"code": "S-HTTP", "kind": "http_node", "config_rev": 1}],
            [_dev("MIX", ("c1", "S-SIM"), ("c2", "S-HTTP"))]))

        assert mgr.driver_owns_serial("MIX") is True
    finally:
        await mgr.shutdown()


async def test_driver_owns_serial_matches_exactly_case_and_whitespace_are_not_folded():
    """Characterisation: same exact-match keying as the route table (no strip/casefold)."""
    mgr = SourceManager(lambda *a: None)
    await mgr.apply_config(_cfg([{"code": "S-BAD", "kind": "bogus", "config_rev": 1}],
                                [_dev("Drv-1", ("c1", "S-BAD"))]))

    assert mgr.driver_owns_serial("Drv-1") is True
    assert mgr.driver_owns_serial("drv-1") is False
    assert mgr.driver_owns_serial(" Drv-1") is False
    assert mgr.driver_owns_serial("Drv-1 ") is False


@pytest.mark.parametrize("serial", [None, 5, 1.5, "", b"DRV", ("DRV",)])
async def test_driver_owns_serial_non_str_hashable_serial_is_false_and_never_raises(serial):
    mgr = SourceManager(lambda *a: None)
    await mgr.apply_config(_cfg([{"code": "S-BAD", "kind": "bogus", "config_rev": 1}],
                                [_dev("DRV", ("c1", "S-BAD"))]))

    assert mgr.driver_owns_serial(serial) is False


@pytest.mark.parametrize("serial", [[], ["DRV"], {"a": 1}])
async def test_driver_owns_serial_unhashable_serial_is_false_and_never_raises(serial):
    """Contract: a non-str serial (here an unhashable one) is never owned by a driver and
    driver_owns_serial never raises (a bare `serial in frozenset` would raise TypeError).
    Neither entry point can produce a non-str serial today (header / topic segment are str)."""
    mgr = SourceManager(lambda *a: None)

    assert mgr.driver_owns_serial(serial) is False


def test_driver_owns_serial_before_any_apply_config_is_false():
    assert SourceManager(lambda *a: None).driver_owns_serial("ANY") is False


# ======================================================================
# 6. EdgeAgent.push_node_reading guard (real agent, tmp SQLite)
# ======================================================================

def _agent(tmp_path, profile):
    settings.state_dir = tmp_path
    settings.uplink_profile = profile
    settings.mqtt_consumer_enabled = False
    settings.main_url = "https://odoo.test"
    settings.acm_url = ""
    return EdgeAgent()


async def _close(agent):
    await agent.odoo.aclose()


async def _declare_driver_serial(agent, serial="DRV1"):
    """`bogus` kind: owned by a driver per config, but the driver never starts (no emission)."""
    await agent.manager.apply_config(_cfg([{"code": "S-BAD", "kind": "bogus", "config_rev": 1}],
                                          [_dev(serial, ("temp", "S-BAD"))]))
    assert agent.manager.driver_owns_serial(serial) is True


def _untouched(agent):
    """True when nothing of a pushed reading reached history, acm rows, outbox or pcm buffer."""
    return (agent.store.history_recent(limit=50) == []
            and (agent.acm_rows is None or agent.acm_rows.backlog() == 0)
            and agent.store.outbox_count() == 0
            and agent._pending == {} and agent._last_enqueued == {})


async def test_acm_push_into_a_driver_serial_returns_false_and_touches_no_store(tmp_path):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    ret = agent.push_node_reading("DRV1", "temp", 99.9, None, 0, time.time(), True)

    assert ret is False
    assert _untouched(agent)       # history is written FIRST in _on_value: the guard is before it
    await _close(agent)


async def test_acm_push_into_a_pushed_node_serial_is_accepted(tmp_path):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    ret = agent.push_node_reading("PUSHED1", "t", 1.5, None, 0, time.time(), True)

    assert ret is True
    assert [(r["serial"], r["ch"], r["v"]) for r in agent.store.history_recent(limit=10)] == [
        ("PUSHED1", "t", 1.5)]
    assert agent.acm_rows.backlog() == 1
    await _close(agent)


async def test_acm_push_with_no_config_at_all_is_accepted(tmp_path):
    agent = _agent(tmp_path, "acm")

    assert agent.push_node_reading("ANY", "t", 1, None, 0, time.time(), True) is True
    assert agent.acm_rows.backlog() == 1
    await _close(agent)


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_non_acm_profiles_still_accept_a_push_into_a_driver_serial(tmp_path, profile):
    """Regression guard: the guard is acm-only, pcm/smt behave as before (return True)."""
    agent = _agent(tmp_path, profile)
    await _declare_driver_serial(agent)

    ret = agent.push_node_reading("DRV1", "temp", 5.0, None, 0, time.time(), True)

    assert ret is True
    assert agent.acm is None
    assert len(agent.store.history_recent(limit=10)) == 1
    if profile == "pcm":
        assert [i["v"] for i in agent._pending["DRV1"]] == [5.0]
    await _close(agent)


async def test_acm_driver_readings_through_on_value_are_not_blocked_by_the_guard(tmp_path):
    """Real driver data arrives via on_reading -> _on_value, never via push_node_reading."""
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    agent._on_value("DRV1", "temp", 21.5, None, 0, time.time(), True)

    assert [(r["serial"], r["v"]) for r in agent.store.history_recent(limit=10)] == [("DRV1", 21.5)]
    assert agent.acm_rows.backlog() == 1
    await _close(agent)


async def test_acm_refusal_warning_is_logged_once_and_carries_no_value(tmp_path, caplog):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)
    caplog.set_level("WARNING", logger="edge.scheduler")

    results = [agent.push_node_reading("DRV1", "temp", 123456.789, "SECRET-STR", 0, None, True)
               for _ in range(5)]
    agent.push_node_reading("DRV1", "other", 1, None, 0, None, True)

    assert results == [False] * 5
    refusals = [r for r in caplog.records if "từ chối" in r.getMessage()]
    assert len(refusals) == 1
    assert "DRV1" in refusals[0].getMessage()
    assert "123456" not in caplog.text and "SECRET-STR" not in caplog.text
    await _close(agent)


async def test_acm_guard_follows_a_config_that_releases_the_serial(tmp_path):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)
    assert agent.push_node_reading("DRV1", "temp", 1, None, 0, time.time(), True) is False

    await agent.manager.apply_config(_cfg([], []))       # the driver source is removed

    assert agent.push_node_reading("DRV1", "temp", 2, None, 0, time.time(), True) is True
    assert agent.acm_rows.backlog() == 1
    await _close(agent)


# ======================================================================
# 7. both entry points end to end on a real agent
# ======================================================================

def _app_for(agent):
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = agent.manager
    app.state.agent = agent
    return TestClient(app, raise_server_exceptions=False)


async def test_http_acm_batch_into_driver_serial_is_accepted_zero_and_stores_nothing(tmp_path):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    resp = _post_items(_app_for(agent), [{"ch": "temp", "v": 99, "q": "ok"},
                                         {"ch": "temp", "v": 98, "q": 0}], serial="DRV1")

    assert resp.status_code == 200 and resp.json() == {"ok": True, "accepted": 0}
    assert _untouched(agent)
    await _close(agent)


async def test_http_acm_text_q_batch_into_a_pushed_node_reaches_history_as_int_q(tmp_path):
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    resp = _post_items(_app_for(agent), [{"ch": "a", "v": 1.0, "q": "ok"},
                                         {"ch": "b", "v": 2.0, "q": "bad"},
                                         {"ch": "c", "v": 3.0, "q": "junk"},
                                         {"ch": "d", "v": 4.0}], serial="PUSHED1")

    assert resp.status_code == 200 and resp.json() == {"ok": True, "accepted": 3}
    rows = {r["ch"]: r["q"] for r in agent.store.history_recent(limit=10)}
    assert rows == {"a": 0, "b": 2, "d": 0}
    assert agent.acm_rows.backlog() == 3
    await _close(agent)


async def test_http_pcm_driver_serial_push_is_still_accepted_with_int_q(tmp_path):
    agent = _agent(tmp_path, "pcm")
    await _declare_driver_serial(agent)

    resp = _post_items(_app_for(agent), [{"ch": "temp", "v": 7, "q": "stale"}], serial="DRV1")

    assert resp.json() == {"ok": True, "accepted": 1}
    assert agent._pending["DRV1"][0]["q"] == 1 and type(agent._pending["DRV1"][0]["q"]) is int
    await _close(agent)


@pytest.mark.parametrize("profile", ["pcm", "acm"])
async def test_mqtt_forward_text_q_reaches_the_agent_as_int_in_both_profiles(
        tmp_path, monkeypatch, profile):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _agent(tmp_path, profile)
    consumer = agent.mqtt_consumer

    _meas(consumer, [{"ch": "a", "v": 1.0, "q": "ok"}, {"ch": "b", "v": 2.0, "q": "sim"},
                     {"ch": "c", "v": 3.0, "q": "junk"}, {"ch": "d", "v": 4.0, "q": 2}],
          serial="PUSHED1")

    assert consumer.stats["forwarded"] == 3 and consumer.stats["bad"] == 0
    rows = {r["ch"]: r["q"] for r in agent.store.history_recent(limit=10)}
    assert rows == {"a": 0, "b": 8, "d": 2}
    if profile == "pcm":
        assert sorted((i["ch"], i["q"]) for i in agent._pending["PUSHED1"]) == [
            ("a", 0), ("b", 8), ("d", 2)]
    else:
        assert agent.acm_rows.backlog() == 3
    await _close(agent)


async def test_mqtt_forward_acm_driver_serial_is_not_counted_and_stores_nothing(
        tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _agent(tmp_path, "acm")
    await _declare_driver_serial(agent)

    _meas(agent.mqtt_consumer, [{"ch": "temp", "v": 99, "q": "ok"}, {"ch": "temp", "v": 98}],
          serial="DRV1")

    assert agent.mqtt_consumer.stats["forwarded"] == 0
    assert agent.mqtt_consumer.stats["messages"] == 1
    assert _untouched(agent)
    await _close(agent)


async def test_mqtt_forward_pcm_driver_serial_is_still_forwarded(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _agent(tmp_path, "pcm")
    await _declare_driver_serial(agent)

    _meas(agent.mqtt_consumer, [{"ch": "temp", "v": 99}], serial="DRV1")

    assert agent.mqtt_consumer.stats["forwarded"] == 1
    await _close(agent)
