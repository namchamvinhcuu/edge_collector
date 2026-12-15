# -*- coding: utf-8 -*-
"""Step 16d round 2: hardening that came out of the reviewer's pre-existing points.

  1. quality.parse_quality bounds a numeric q to int32 (both node entry points skip the item).
  2. SourceDriver._emit reads q through parse_quality: unusable q -> the reading is dropped,
     one WARNING per driver instance; MqttDriver._handle hands the raw q to _emit.
  3. SourceManager.touch_node is bounded (NODE_SEEN_MAX, LRU).
  4. MqttConsumer.lamps is bounded (LAMPS_MAX, evicts the oldest-INSERTED lamp).

No network: MqttDriver is never started (only `_handle` is called), the manager runs no driver."""
import json
import logging
import types

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.manager as manager_mod
import edge_collector.mqtt_consumer as mqtt_consumer_mod
import edge_collector.node_api as node_api
import edge_collector.quality as quality_mod
from edge_collector.config import settings
from edge_collector.drivers.base import SourceDriver
from edge_collector.drivers.mqtt import MqttDriver
from edge_collector.drivers.sim import SimDriver
from edge_collector.manager import SourceManager
from edge_collector.mqtt_consumer import MqttConsumer


@pytest.fixture(autouse=True)
def _fresh_q_warning_throttle(monkeypatch):
    # The throttle state lives in quality.py (step 16e: moved out of node_api so the agent path
    # needs no fastapi); patching the node_api attribute would now raise AttributeError.
    monkeypatch.setattr(quality_mod, "_unusable_q_logged_at", float("-inf"))


# ======================================================================
# 1. int32 bound at both node entry points
# ======================================================================

class _RecAgent:
    def __init__(self):
        self.pushed = []
        self.manager = _Mgr()

    def push_node_reading(self, serial, ch, v, s, q, ts, stable):
        self.pushed.append((ch, q))
        return True


class _Mgr:
    def touch_node(self, serial):
        pass

    def cached_node_api_key(self, serial):
        return None


_BOUNDARY_ITEMS = [
    {"ch": "max", "v": 1, "q": 2 ** 31 - 1},
    {"ch": "over", "v": 1, "q": 2 ** 31},
    {"ch": "min", "v": 1, "q": -2 ** 31},
    {"ch": "under", "v": 1, "q": -2 ** 31 - 1},
    {"ch": "strover", "v": 1, "q": "2147483648"},
    {"ch": "huge", "v": 1, "q": 10 ** 30},
    {"ch": "hugestr", "v": 1, "q": str(10 ** 20)},
    {"ch": "ok", "v": 1, "q": 8},
]
_BOUNDARY_EXPECTED = [("max", 2 ** 31 - 1), ("min", -2 ** 31), ("ok", 8)]


def test_http_measurements_skips_numeric_q_outside_int32_and_keeps_the_boundaries():
    agent = _RecAgent()
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = _Mgr()
    app.state.agent = agent

    resp = TestClient(app, raise_server_exceptions=False).post(
        "/node/v1/measurements", headers={"X-Device-Serial": "N1"},
        content=json.dumps({"items": _BOUNDARY_ITEMS}))

    assert resp.status_code == 200 and resp.json() == {"ok": True, "accepted": 3}
    assert agent.pushed == _BOUNDARY_EXPECTED


def test_mqtt_consumer_skips_numeric_q_outside_int32_and_keeps_the_boundaries(monkeypatch):
    monkeypatch.setattr(settings, "mqtt_consumer_forward", True)
    agent = _RecAgent()
    consumer = MqttConsumer(agent)

    consumer._handle("fms/N1/meas", json.dumps({"items": _BOUNDARY_ITEMS}).encode())

    assert agent.pushed == _BOUNDARY_EXPECTED
    assert consumer.stats["forwarded"] == 3 and consumer.stats["bad"] == 0


# ======================================================================
# 2. SourceDriver._emit / MqttDriver._handle
# ======================================================================

def _driver(cls=MqttDriver, code="M1"):
    got = []

    def on_reading(ch, v, s, q, ts, stable):
        got.append((ch, v, s, q, stable))

    return cls({"code": code, "topic_base": "factory"}, [], on_reading), got


def _drv_warns(caplog):
    return [r for r in caplog.records if r.name == "edge.drivers" and r.levelname == "WARNING"]


@pytest.mark.parametrize("q,expected", [("ok", 0), ("stale", 1), ("bad", 2), ("SIM", 8),
                                        (" Stale ", 1), (2, 2), ("3", 3), (True, 1), (None, 0),
                                        ("", 0), (0, 0), (2 ** 31 - 1, 2 ** 31 - 1)])
def test_mqtt_driver_json_payload_q_is_parsed_to_an_int(q, expected):
    drv, got = _driver()
    payload = {"ch": "t", "v": 1.5, "q": q}

    drv._handle("factory/x", json.dumps(payload).encode())

    assert got == [("t", 1.5, None, expected, None)]
    assert type(got[0][3]) is int


def test_mqtt_driver_missing_q_defaults_to_zero():
    drv, got = _driver()

    drv._handle("factory/x", b'{"ch": "t", "v": 2}')

    assert got == [("t", 2, None, 0, None)]


@pytest.mark.parametrize("raw_q", ['"nope"', "1e999", str(10 ** 30), "[1]", "2147483648",
                                   '"2147483648"', "-2147483649", '{"a": 1}'])
def test_mqtt_driver_unusable_q_drops_the_reading_without_raising(raw_q):
    drv, got = _driver()
    payload = ('{"ch": "t", "v": 99.5, "q": %s}' % raw_q).encode()

    drv._handle("factory/x", payload)                 # used to raise ValueError for "nope"

    assert got == []


def test_mqtt_driver_unusable_q_logs_one_warning_per_driver_with_repr_and_no_value(caplog):
    drv, got = _driver(code="SRC-1")
    caplog.set_level("WARNING", logger="edge.drivers")

    for raw_q in ('"nope"', "1e999", "[1]", str(10 ** 30)):
        drv._handle("factory/x", ('{"ch": "chan\\nX", "v": "SECRETVALUE", "q": %s}' % raw_q).encode())
    drv._handle("factory/x", b'{"ch": "good", "v": 1, "q": "ok"}')

    warns = _drv_warns(caplog)
    assert len(warns) == 1
    text = warns[0].getMessage()
    assert "SRC-1" in text and "'chan\\nX'" in text and "\n" not in text
    assert "SECRETVALUE" not in text and "99" not in text
    assert got == [("good", 1, None, 0, None)]        # later good readings still flow


def test_each_driver_instance_has_its_own_warning_flag(caplog):
    drv_a, _ = _driver(code="A")
    drv_b, _ = _driver(code="B")
    caplog.set_level("WARNING", logger="edge.drivers")

    for drv in (drv_a, drv_b, drv_a, drv_b):
        drv._handle("factory/x", b'{"ch": "t", "q": "nope"}')

    assert [("A" in r.getMessage(), "B" in r.getMessage()) for r in _drv_warns(caplog)] == [
        (True, False), (False, True)]


def test_mqtt_driver_plain_text_payloads_are_unchanged():
    drv, got = _driver()

    drv._handle("factory/line1/temp", b"21.5")
    drv._handle("factory/line1/state", b"RUNNING")

    assert got == [("line1_temp", 21.5, None, 0, True), ("line1_state", None, "RUNNING", 0, True)]


def test_mqtt_driver_json_without_ch_falls_back_to_the_text_path_with_q_zero():
    drv, got = _driver()

    drv._handle("factory/a", b'{"v": 1, "q": "nope"}')

    assert got == [("a", None, '{"v": 1, "q": "nope"}', 0, True)]


@pytest.mark.parametrize("q,expected", [(0, 0), (2, 2), (8, 8), (None, 0), (1, 1)])
def test_other_drivers_emit_numeric_q_exactly_as_before(q, expected):
    drv, got = _driver(SimDriver, code="SIM1")

    drv._emit("t", v=1.0, q=q, stable=True)

    assert got == [("t", 1.0, None, expected, True)]


def test_emit_default_q_is_zero_and_ts_defaults_to_now():
    seen = []
    drv = SourceDriver({"code": "X"}, [], lambda *a: seen.append(a))

    drv._emit("t", v=3)

    ch, v, s, q, ts, stable = seen[0]
    assert (ch, v, s, q, stable) == ("t", 3, None, 0, None)
    assert isinstance(ts, float) and ts > 1_600_000_000


def test_emit_keeps_an_explicit_ts():
    seen = []
    drv = SourceDriver({"code": "X"}, [], lambda *a: seen.append(a))

    drv._emit("t", v=3, ts=123.5)

    assert seen[0][4] == 123.5


# ======================================================================
# 3. touch_node LRU bound
# ======================================================================

def test_touch_node_retouch_moves_to_the_end_and_a_full_table_evicts_the_least_recent(monkeypatch):
    monkeypatch.setattr(manager_mod, "NODE_SEEN_MAX", 3)
    mgr = SourceManager(lambda *a: None)
    for s in ("A", "B", "C"):
        mgr.touch_node(s)

    mgr.touch_node("A")                         # A is now the most recent, B the oldest
    assert mgr.known_node_serials() == ["B", "C", "A"]
    mgr.touch_node("D")                         # full + new serial -> evict B

    assert mgr.known_node_serials() == ["C", "A", "D"]
    assert len(mgr.known_node_serials()) == 3


def test_touch_node_retouch_when_full_does_not_evict_anybody(monkeypatch):
    monkeypatch.setattr(manager_mod, "NODE_SEEN_MAX", 3)
    mgr = SourceManager(lambda *a: None)
    for s in ("A", "B", "C"):
        mgr.touch_node(s)

    mgr.touch_node("B")

    assert sorted(mgr.known_node_serials()) == ["A", "B", "C"]
    assert mgr.known_node_serials()[-1] == "B"


def test_touch_node_updates_the_timestamp_of_a_retouched_serial(monkeypatch):
    mgr = SourceManager(lambda *a: None)
    clock = iter([100.0, 200.0])
    # module-level namespace stand-in: patching manager_mod.time.time would patch the real
    # `time` module for the whole process
    monkeypatch.setattr(manager_mod, "time", types.SimpleNamespace(time=lambda: next(clock)))

    mgr.touch_node("A")
    mgr.touch_node("A")

    assert mgr._node_last_seen == {"A": 200.0}


def test_touch_node_real_cap_is_5000_and_a_flood_keeps_a_regularly_touched_serial():
    assert manager_mod.NODE_SEEN_MAX == 5000
    mgr = SourceManager(lambda *a: None)
    mgr.touch_node("REAL")

    for i in range(6000):
        mgr.touch_node("junk-%d" % i)
        if i % 100 == 0:
            mgr.touch_node("REAL")              # the real node reports regularly

    seen = mgr.known_node_serials()
    assert len(seen) <= 5000
    assert "REAL" in seen and "junk-5999" in seen and "junk-0" not in seen
    assert mgr.has_node_or_driver("REAL", "any") is True


def test_touch_node_normal_use_below_the_cap_is_unchanged():
    mgr = SourceManager(lambda *a: None)

    for s in ("N1", "N2", "N1", "N3"):
        mgr.touch_node(s)

    assert sorted(mgr.known_node_serials()) == ["N1", "N2", "N3"]
    assert mgr.has_node_or_driver("N2", "x") is True
    assert mgr.has_node_or_driver("N9", "x") is False


# ======================================================================
# 4. lamps cap
# ======================================================================

class _LampAgent:
    def __init__(self):
        self.manager = _Mgr()

    def push_node_reading(self, *a):
        return True


def _lamp(consumer, ch, v=1, serial="N1"):
    consumer._handle("fms/%s/meas" % serial, json.dumps({"items": [{"ch": ch, "v": v}]}).encode())


def test_lamps_full_table_evicts_the_oldest_inserted_and_an_update_does_not_reorder(monkeypatch):
    monkeypatch.setattr(mqtt_consumer_mod, "LAMPS_MAX", 3)
    consumer = MqttConsumer(_LampAgent())
    for ch in ("relay_a", "relay_b", "relay_c"):
        _lamp(consumer, ch)

    _lamp(consumer, "relay_a", v=0)             # update the OLDEST one: no eviction, no reorder
    assert list(consumer.lamps) == ["relay_a", "relay_b", "relay_c"]
    assert consumer.lamps["relay_a"]["v"] == 0

    _lamp(consumer, "relay_d")                  # new + full -> evict the oldest INSERTED (a)

    assert list(consumer.lamps) == ["relay_b", "relay_c", "relay_d"]


def test_lamps_non_relay_channels_never_enter_the_table(monkeypatch):
    monkeypatch.setattr(mqtt_consumer_mod, "LAMPS_MAX", 2)
    consumer = MqttConsumer(_LampAgent())

    for ch in ("temp", "weight", "pressure"):
        _lamp(consumer, ch)

    assert consumer.lamps == {}


def test_lamps_real_cap_is_1000_and_a_flood_stays_bounded():
    assert mqtt_consumer_mod.LAMPS_MAX == 1000
    consumer = MqttConsumer(_LampAgent())
    for i in range(1200):
        _lamp(consumer, "relay_%d" % i)

    assert len(consumer.lamps) == 1000
    assert "relay_0" not in consumer.lamps and "relay_199" not in consumer.lamps
    assert "relay_200" in consumer.lamps and "relay_1199" in consumer.lamps


def test_lamps_below_the_cap_behave_as_before(monkeypatch):
    consumer = MqttConsumer(_LampAgent())

    _lamp(consumer, "relay_red", v=1, serial="NODE1")

    assert consumer.lamps["relay_red"]["v"] == 1
    assert consumer.lamps["relay_red"]["serial"] == "NODE1"
