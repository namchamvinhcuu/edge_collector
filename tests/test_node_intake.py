# -*- coding: utf-8 -*-
"""Step 16f (plan acm-edge-upgrade): `node_intake.ingest_measurements`, the FastAPI-free core of
/node/v1/measurements (called in-process by the Android host; node_api is a thin wrapper).

  1. parity: the core and the HTTP route push IDENTICAL args to the same recording fake agent and
     agree on the accepted count (the HTTP body stays {"ok": True, "accepted": n}, no "skipped")
  2. skipped semantics, cap of 1000, ts conversion, `is False` identity, throttled warning
  3. non-list input, exceptions propagate
  4. a real EdgeAgent under profile acm (tmp SQLite): driver serial refused, pushed node accepted
  5. the module imports nothing but `.quality` from the package

No network, no device: the real EdgeAgent runs on a tmp SQLite and declares a source of the
unknown kind `bogus` (its driver never starts, never emits)."""
import copy
import json
import subprocess
import sys
import time
import types
from pathlib import Path
from unittest import mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.node_api as node_api
import edge_collector.node_intake as node_intake
import edge_collector.quality as quality_mod
from edge_collector.config import settings
from edge_collector.node_intake import MAX_ITEMS, ingest_measurements
from edge_collector.scheduler import EdgeAgent

pytestmark = pytest.mark.anyio

REPO = Path(__file__).resolve().parent.parent
SERIAL = "NODE1"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _fresh_q_warning_throttle(monkeypatch):
    """Both process-wide throttles start open in every test: quality's (unusable q) and, since
    step 16g, node_intake's (wrong-typed input). monkeypatch restores the old value afterwards."""
    monkeypatch.setattr(quality_mod, "_unusable_q_logged_at", float("-inf"))
    monkeypatch.setattr(node_intake, "_wrong_type_logged_at", float("-inf"))


class _RecAgent:
    """Records every push. `refuse_chs` = channels answered with False; `ret` = reply otherwise."""

    def __init__(self, refuse_chs=(), ret=True):
        self.pushed = []
        self.refuse_chs = set(refuse_chs)
        self.ret = ret

    def push_node_reading(self, serial, ch, v, s, q, ts, stable):
        self.pushed.append((serial, ch, v, s, q, ts, stable))
        return False if ch in self.refuse_chs else self.ret


class _FakeManager:
    def cached_node_api_key(self, serial):
        return None

    def touch_node(self, serial):
        pass


def _client(agent):
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = _FakeManager()
    app.state.agent = agent
    return TestClient(app, raise_server_exceptions=False)


def _http(agent, items, serial=SERIAL):
    resp = _client(agent).post("/node/v1/measurements", headers={"X-Device-Serial": serial},
                               content=json.dumps({"items": items}))
    assert resp.status_code == 200
    return resp.json()


def _warns(caplog):
    return [r for r in caplog.records if r.name == "edge.node_api" and r.levelname == "WARNING"]


# ======================================================================
# 1. parity table: core vs HTTP route, same recording fake agent
# ======================================================================

_BIG_DIGITS = "9" * 5000

# id -> (items, refuse_chs, expected accepted, expected skipped)
_PARITY = {
    "empty": ([], (), 0, 0),
    "mixed-q": ([
        {"ch": "a", "v": 1.0, "q": 2},                # int q
        {"ch": "b", "v": 2.0, "q": "ok"},             # text q
        {"ch": "c", "v": 3.0, "q": "nonsense"},       # garbage -> skipped
        {"ch": "d", "v": 4.0},                        # missing q -> 0
        {"ch": "e", "v": 5.0, "q": " BAD "},
        {"ch": "f", "v": 6.0, "q": ["x"]},            # skipped
        {"ch": "g", "v": 7.0, "q": _BIG_DIGITS},      # skipped
        {"ch": "h", "v": 8.0, "q": True},             # legacy bool
    ], (), 5, 3),
    "int32-edges": ([
        {"ch": "max", "v": 1, "q": 2 ** 31 - 1},
        {"ch": "over", "v": 1, "q": 2 ** 31},         # skipped
        {"ch": "min", "v": 1, "q": -2 ** 31},
        {"ch": "under", "v": 1, "q": -2 ** 31 - 1},   # skipped
        {"ch": "strover", "v": 1, "q": "2147483648"},  # skipped
    ], (), 2, 3),
    "not-counted-shapes": (["str", 5, None, [1], {"v": 1}, {"ch": "", "v": 1}, {"ch": 0, "v": 1},
                            {"ch": "ok", "v": 1}], (), 1, 0),
    "ts-variants": ([
        {"ch": "ms", "v": 1, "ts": 1500},
        {"ch": "msf", "v": 1, "ts": 1500.5},
        {"ch": "zero", "v": 1, "ts": 0},
        {"ch": "str", "v": 1, "ts": "1500"},
        {"ch": "null", "v": 1, "ts": None},
        {"ch": "bool", "v": 1, "ts": True},
        {"ch": "list", "v": 1, "ts": [1]},
        {"ch": "none-at-all", "v": 1},
    ], (), 8, 0),
    "passthrough-fields": ([
        {"ch": "x", "v": "txt", "s": "A", "stable": False, "q": 0, "ts": 2000},
        {"ch": "y", "v": None, "s": None, "stable": None},
        {"ch": "z", "v": [1, 2], "s": {"k": 1}, "stable": "yes"},
    ], (), 3, 0),
    "refused-only": ([{"ch": "a", "v": 1}, {"ch": "b", "v": 2}], ("a", "b"), 0, 2),
    "refused+unusable+ignored": ([
        {"ch": "a", "v": 1},                          # refused
        {"ch": "b", "v": 2, "q": "junk"},             # unusable
        "junk-item",                                  # ignored
        {"v": 3},                                     # ignored (no ch)
        {"ch": "c", "v": 4},                          # accepted
        {"ch": "d", "v": 5, "q": {"k": 1}},           # unusable
    ], ("a",), 1, 3),
}


@pytest.mark.parametrize("case", list(_PARITY))
def test_core_and_http_route_agree_on_pushed_args_and_accepted_count(case):
    items, refuse, want_acc, want_skip = _PARITY[case]
    core_agent, http_agent = _RecAgent(refuse), _RecAgent(refuse)

    # the HTTP body is JSON, so feed the core the same JSON-normalised items
    res = ingest_measurements(core_agent, SERIAL, json.loads(json.dumps(items)))
    body = _http(http_agent, items)

    assert res == {"accepted": want_acc, "skipped": want_skip}
    assert body == {"ok": True, "accepted": want_acc}          # no "skipped" on the wire
    assert core_agent.pushed == http_agent.pushed
    assert all(type(p[4]) is int for p in core_agent.pushed)   # q always reaches the agent as int


def test_http_route_keeps_exactly_the_old_body_keys_and_never_leaks_skipped():
    body = _http(_RecAgent(refuse_chs={"a"}), [{"ch": "a", "v": 1}, {"ch": "b", "q": "zz"}])

    assert body == {"ok": True, "accepted": 0}
    assert set(body) == {"ok", "accepted"}


def test_node_api_wraps_the_core_instead_of_keeping_its_own_loop():
    assert node_api.ingest_measurements is node_intake.ingest_measurements


def test_http_route_still_logs_info_accepted_n_of_len_items(caplog):
    caplog.set_level("INFO", logger="edge.node_api")

    _http(_RecAgent(), [{"ch": "a", "v": 1}, "junk", {"ch": "b", "v": 2}])

    infos = [r.getMessage() for r in caplog.records
             if r.name == "edge.node_api" and r.levelname == "INFO" and "accepted" in r.getMessage()]
    assert infos == ["node NODE1: accepted 2/3 readings"]


def test_http_route_logs_no_info_line_when_nothing_was_accepted(caplog):
    caplog.set_level("INFO", logger="edge.node_api")

    _http(_RecAgent(refuse_chs={"a"}), [{"ch": "a", "v": 1}])

    assert [r for r in caplog.records if r.name == "edge.node_api" and r.levelname == "INFO"
            and "accepted" in r.getMessage()] == []


def test_http_route_non_list_items_is_still_ok_false_and_never_reaches_the_core(monkeypatch):
    agent = _RecAgent()
    monkeypatch.setattr(node_api, "ingest_measurements",
                        lambda *a, **k: pytest.fail("core must not run"))

    resp = _client(agent).post("/node/v1/measurements", headers={"X-Device-Serial": SERIAL},
                               json={"items": "x"})

    assert resp.status_code == 200 and resp.json() == {"ok": False, "error": "items phải là list"}


# ======================================================================
# 2. core semantics
# ======================================================================

def test_exact_args_reach_the_agent_with_ts_converted_from_ms_to_seconds():
    agent = _RecAgent()

    res = ingest_measurements(agent, "S9", [
        {"ch": "t", "v": 1.5, "s": "kg", "q": "stale", "ts": 1500, "stable": True}])

    assert res == {"accepted": 1, "skipped": 0}
    assert agent.pushed == [("S9", "t", 1.5, "kg", 1, 1.5, True)]


@pytest.mark.parametrize("ts,expected", [
    (1500, 1.5), (1500.5, 1.5005), (0, 0.0), (-2000, -2.0), (True, 0.001), (False, 0.0),
    ("1500", None), (None, None), ([1], None), ({"a": 1}, None),
])
def test_ts_numeric_is_ms_to_seconds_anything_else_is_none(ts, expected):
    agent = _RecAgent()

    ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1, "ts": ts}])

    assert agent.pushed[0][5] == expected


def test_missing_ts_key_is_none():
    agent = _RecAgent()

    ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1}])

    assert agent.pushed[0][5] is None


def test_skipped_counts_unusable_q_and_refused_but_not_non_dict_or_missing_ch():
    agent = _RecAgent(refuse_chs={"r1", "r2"})
    items = [
        {"ch": "ok1", "v": 1}, {"ch": "ok2", "v": 1, "q": "ok"},      # accepted: 2
        {"ch": "r1", "v": 1}, {"ch": "r2", "v": 1},                   # refused: 2
        {"ch": "u1", "v": 1, "q": "bad-text"},                        # unusable: 1
        {"ch": "u2", "v": 1, "q": 2 ** 31},                           # unusable: 1
        None, "x", 3, [1], {"v": 1}, {"ch": ""}, {"ch": None},        # not counted anywhere
    ]

    res = ingest_measurements(agent, SERIAL, items)

    assert res == {"accepted": 2, "skipped": 4}
    assert [p[1] for p in agent.pushed] == ["ok1", "ok2", "r1", "r2"]   # unusable never offered


def test_unusable_q_item_is_never_offered_to_the_agent():
    agent = _RecAgent()

    ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1, "q": "zzz"}])

    assert agent.pushed == []


@pytest.mark.parametrize("ret,counts_as", [
    (False, "skipped"), (None, "accepted"), (True, "accepted"), (0, "accepted"), ("", "accepted"),
    ([], "accepted"), (mock.Mock(), "accepted"),
])
def test_only_the_identity_False_is_a_refusal(ret, counts_as):
    """`is False`, not falsy: a legacy agent/fake returning None (or 0) still counts as accepted."""
    agent = _RecAgent(ret=ret)

    res = ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1}, {"ch": "b", "v": 2}])

    assert res == ({"accepted": 0, "skipped": 2} if counts_as == "skipped"
                   else {"accepted": 2, "skipped": 0})


def test_mock_agent_return_value_is_accepted_and_called_with_positional_args():
    agent = mock.Mock()

    res = ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1, "q": 2, "ts": 1000}])

    assert res == {"accepted": 1, "skipped": 0}
    agent.push_node_reading.assert_called_once_with(SERIAL, "a", 1, None, 2, 1.0, None)


def test_max_items_constant_is_one_thousand():
    assert MAX_ITEMS == 1000


def test_only_the_first_1000_items_are_read_the_1001st_is_ignored():
    agent = _RecAgent()
    items = [{"ch": "c%d" % i, "v": i} for i in range(1000)] + [{"ch": "LAST", "v": 0}]

    res = ingest_measurements(agent, SERIAL, items)

    assert res == {"accepted": 1000, "skipped": 0}
    assert len(agent.pushed) == 1000 and "LAST" not in [p[1] for p in agent.pushed]


def test_items_past_the_cap_are_neither_pushed_nor_counted_as_skipped(caplog):
    caplog.set_level("WARNING", logger="edge.node_api")
    agent = _RecAgent(refuse_chs={"late-refused"})
    items = [{"ch": "c%d" % i, "v": i} for i in range(1000)] + [
        {"ch": "late-refused", "v": 1}, {"ch": "late-bad-q", "v": 1, "q": "zz"}]

    res = ingest_measurements(agent, SERIAL, items)

    assert res == {"accepted": 1000, "skipped": 0}
    assert _warns(caplog) == []


def test_cap_counts_ignored_junk_items_too_so_a_valid_item_after_1000_junk_is_dropped():
    agent = _RecAgent()

    res = ingest_measurements(agent, SERIAL, ["junk"] * 1000 + [{"ch": "a", "v": 1}])

    assert res == {"accepted": 0, "skipped": 0} and agent.pushed == []


def test_1000th_item_is_still_read():
    agent = _RecAgent()
    items = [{"v": 0}] * 999 + [{"ch": "edge", "v": 1}]

    res = ingest_measurements(agent, SERIAL, items)

    assert res == {"accepted": 1, "skipped": 0} and agent.pushed[0][1] == "edge"


def _clock(monkeypatch, start):
    now = [start]
    monkeypatch.setattr(quality_mod, "time", types.SimpleNamespace(
        monotonic=lambda: now[0], time=time.time))
    return now


def test_one_aggregated_warning_per_call_carries_the_unusable_count_not_the_refused(
        monkeypatch, caplog):
    _clock(monkeypatch, 1000.0)
    caplog.set_level("WARNING", logger="edge.node_api")
    agent = _RecAgent(refuse_chs={"r"})

    ingest_measurements(agent, "NODE-W", [
        {"ch": "u1", "q": "x"}, {"ch": "u2", "q": "y"}, {"ch": "u3", "q": "z"},
        {"ch": "r", "v": 1}, {"ch": "r", "v": 2}])

    warns = _warns(caplog)
    assert len(warns) == 1
    msg = warns[0].getMessage()
    assert "'NODE-W'" in msg and " 3 " in msg          # 3 unusable; the 2 refused are not in it


def test_warning_is_throttled_across_calls_and_logs_again_after_60s(monkeypatch, caplog):
    now = _clock(monkeypatch, 1000.0)
    caplog.set_level("WARNING", logger="edge.node_api")
    agent = _RecAgent()
    bad = [{"ch": "u", "q": "zz"}]

    ingest_measurements(agent, SERIAL, bad)
    now[0] = 1030.0
    ingest_measurements(agent, SERIAL, bad)
    now[0] = 1060.0
    ingest_measurements(agent, SERIAL, bad)

    assert len(_warns(caplog)) == 2


def test_no_warning_when_every_q_is_usable_or_only_refusals_happen(caplog):
    caplog.set_level("WARNING", logger="edge.node_api")

    ingest_measurements(_RecAgent(refuse_chs={"a"}), SERIAL,
                        [{"ch": "a", "v": 1}, {"ch": "b", "q": "ok"}])

    assert _warns(caplog) == []


def test_items_are_not_mutated_and_the_result_is_a_fresh_plain_dict():
    items = [{"ch": "a", "v": 1, "q": "ok", "ts": 1000}, {"ch": "b", "q": "junk"}]
    before = copy.deepcopy(items)

    res = ingest_measurements(_RecAgent(), SERIAL, items)

    assert items == before
    assert type(res) is dict and set(res) == {"accepted", "skipped"}


# ======================================================================
# 3. non-list input and exceptions
# ======================================================================

@pytest.mark.parametrize("bad", [None, {}, {"ch": "a"}, "abc", b"abc", 5, 1.5, True, object()])
def test_non_list_items_give_zeros_and_never_touch_the_agent(bad):
    agent = _RecAgent()

    res = ingest_measurements(agent, SERIAL, bad)

    assert res == {"accepted": 0, "skipped": 0} and agent.pushed == []


def test_tuple_items_are_accepted_like_a_list():
    agent = _RecAgent()

    res = ingest_measurements(agent, SERIAL, ({"ch": "a", "v": 1}, {"ch": "b", "q": "x"}))

    assert res == {"accepted": 1, "skipped": 1}
    assert [p[1] for p in agent.pushed] == ["a"]


def test_other_sequences_and_iterables_are_treated_as_not_a_list_and_give_zeros():
    """DOCUMENTED LIMIT (reviewer asked): only list/tuple are read. A generator, a set, a range,
    a deque, a dict view or a Kotlin/Java list proxy (anything that is not a list/tuple subclass)
    yields zeros instead of being iterated; the caller must hand over a real Python list."""
    from collections import deque

    class _Proxy:                                   # looks like a Java List seen from Chaquopy
        def __init__(self, data):
            self._d = data

        def __len__(self):
            return len(self._d)

        def __iter__(self):
            return iter(self._d)

        def __getitem__(self, i):
            return self._d[i]

    agent = _RecAgent()
    one = {"ch": "a", "v": 1}
    gen = (x for x in [one])
    for other in (gen, {0: one}.values(), deque([one]), _Proxy([one]), range(3), iter([one])):
        assert ingest_measurements(agent, SERIAL, other) == {"accepted": 0, "skipped": 0}

    assert agent.pushed == []
    assert next(gen) == one                          # the generator was not consumed either


def test_list_and_tuple_subclasses_are_accepted():
    class _L(list):
        pass

    class _T(tuple):
        pass

    agent = _RecAgent()

    assert ingest_measurements(agent, SERIAL, _L([{"ch": "a"}])) == {"accepted": 1, "skipped": 0}
    assert ingest_measurements(agent, SERIAL, _T([{"ch": "b"}])) == {"accepted": 1, "skipped": 0}


def test_exception_from_the_agent_propagates_and_earlier_items_stay_pushed():
    class _Boom(_RecAgent):
        def push_node_reading(self, serial, ch, *a):
            if ch == "boom":
                raise RuntimeError("agent exploded")
            return super().push_node_reading(serial, ch, *a)

    agent = _Boom()

    with pytest.raises(RuntimeError, match="agent exploded"):
        ingest_measurements(agent, SERIAL, [{"ch": "a", "v": 1}, {"ch": "boom", "v": 2},
                                            {"ch": "c", "v": 3}])

    assert [p[1] for p in agent.pushed] == ["a"]     # no swallow, no continue past the failure


def test_http_route_turns_an_agent_exception_into_a_500_as_before():
    class _Boom(_RecAgent):
        def push_node_reading(self, *a):
            raise RuntimeError("agent exploded")

    resp = _client(_Boom()).post("/node/v1/measurements", headers={"X-Device-Serial": SERIAL},
                                 content=json.dumps({"items": [{"ch": "a", "v": 1}]}))

    assert resp.status_code == 500


# ======================================================================
# 4. real EdgeAgent under profile acm
# ======================================================================

def _agent(tmp_path, profile="acm"):
    settings.state_dir = tmp_path
    settings.uplink_profile = profile
    settings.mqtt_consumer_enabled = False
    settings.main_url = "https://odoo.test"
    settings.acm_url = ""
    return EdgeAgent()


async def _declare_driver_serial(agent, serial="DRV1"):
    await agent.manager.apply_config({
        "config_version": 1,
        "sources": [{"code": "S-BAD", "kind": "bogus", "config_rev": 1}],
        "devices": [{"serial": serial, "channels": [{"code": "temp", "source": "S-BAD"}]}]})
    assert agent.manager.driver_owns_serial(serial) is True


def _untouched(agent):
    return (agent.store.history_recent(limit=50) == []
            and (agent.acm_rows is None or agent.acm_rows.backlog() == 0)
            and agent.store.outbox_count() == 0
            and agent._pending == {} and agent._last_enqueued == {})


async def test_real_agent_acm_driver_serial_batch_is_refused_skipped_and_stores_nothing(tmp_path):
    agent = _agent(tmp_path)
    await _declare_driver_serial(agent)

    res = ingest_measurements(agent, "DRV1", [{"ch": "temp", "v": 99, "q": "ok"},
                                              {"ch": "temp", "v": 98, "q": 0},
                                              {"ch": "temp", "v": 97, "q": "junk"}])

    assert res == {"accepted": 0, "skipped": 3}        # 2 refused by the agent + 1 unusable q
    assert _untouched(agent)
    await agent.odoo.aclose()


async def test_real_agent_acm_pushed_node_serial_is_accepted_and_reaches_history_as_int_q(
        tmp_path):
    agent = _agent(tmp_path)
    await _declare_driver_serial(agent)

    res = ingest_measurements(agent, "PUSHED1", [
        {"ch": "a", "v": 1.0, "q": "ok"}, {"ch": "b", "v": 2.0, "q": "bad"},
        {"ch": "c", "v": 3.0, "q": "junk"}, {"ch": "d", "v": 4.0}, "ignored"])

    assert res == {"accepted": 3, "skipped": 1}
    rows = {r["ch"]: r["q"] for r in agent.store.history_recent(limit=10)}
    assert rows == {"a": 0, "b": 2, "d": 0}
    assert agent.acm_rows.backlog() == 3
    await agent.odoo.aclose()


async def test_real_agent_core_and_http_route_give_the_same_outcome(tmp_path):
    items = [{"ch": "temp", "v": 5, "q": "ok"}, {"ch": "temp", "v": 6, "q": "zz"}]
    (tmp_path / "core").mkdir()
    (tmp_path / "http").mkdir()
    core_agent = _agent(tmp_path / "core")
    await _declare_driver_serial(core_agent)
    core = ingest_measurements(core_agent, "DRV1", items)
    http_agent = _agent(tmp_path / "http")
    await _declare_driver_serial(http_agent)
    app = FastAPI()
    app.include_router(node_api.router)
    app.state.manager = http_agent.manager
    app.state.agent = http_agent
    body = TestClient(app, raise_server_exceptions=False).post(
        "/node/v1/measurements", headers={"X-Device-Serial": "DRV1"},
        content=json.dumps({"items": items})).json()

    assert core == {"accepted": 0, "skipped": 2}
    assert body == {"ok": True, "accepted": core["accepted"]}
    assert _untouched(core_agent) and _untouched(http_agent)
    await core_agent.odoo.aclose()
    await http_agent.odoo.aclose()


# ======================================================================
# 5. the core pulls nothing but `.quality` from the package
# ======================================================================

def test_node_intake_imports_only_quality_from_the_package_and_no_web_stack():
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "import edge_collector.node_intake; "
        "bad = sorted(m for m in sys.modules if m.split('.')[0] in "
        "('fastapi', 'starlette', 'pydantic', 'uvicorn', 'anyio', 'httpx')); "
        "ours = sorted(m for m in sys.modules if m.split('.')[0] == 'edge_collector'); "
        "print('BAD=%r' % bad); print('OURS=%r' % ours)")
    proc = subprocess.run([sys.executable, "-I", "-c", code, str(REPO)], capture_output=True,
                          text=True, timeout=60, cwd=str(REPO / "tests"))

    assert proc.returncode == 0, proc.stderr
    assert "BAD=[]" in proc.stdout, proc.stdout
    assert ("OURS=['edge_collector', 'edge_collector.node_intake', 'edge_collector.quality']"
            in proc.stdout), proc.stdout


# ======================================================================
# 6. step 16g: one throttled WARNING for wrong-typed input (logger "edge.node_intake")
# ======================================================================

_SECRET = "SECRET-PAYLOAD-417"      # secret-allow: sentinel payload value, must never reach a log line


def _tw(caplog):
    """WARNINGs of the wrong-type channel only (quality's unusable-q one lives on edge.node_api)."""
    return [r for r in caplog.records
            if r.name == "edge.node_intake" and r.levelname == "WARNING"]


def _intake_clock(monkeypatch, start):
    """node_intake.time replaced by a namespace (patching time.monotonic itself would also move
    the asyncio/anyio clock)."""
    now = [start]
    monkeypatch.setattr(node_intake, "time", types.SimpleNamespace(
        monotonic=lambda: now[0], time=time.time))
    return now


class _HashMap:
    """Stand-in for a Chaquopy java.util.Map proxy: dict-like, but not a dict."""

    def __init__(self, data):
        self._d = data

    def get(self, key, default=None):
        return self._d.get(key, default)


class _JavaList:
    """Stand-in for a Chaquopy java.util.List proxy: sized, iterable, indexable, not a list."""

    def __init__(self, data):
        self._d = data

    def __len__(self):
        return len(self._d)

    def __iter__(self):
        return iter(self._d)

    def __getitem__(self, i):
        return self._d[i]


def _generator():
    return (x for x in [{"ch": _SECRET, "v": _SECRET}])


# (id, factory building a container that carries the secret, expected type name)
_BAD_CONTAINERS = [
    ("none", lambda: None, "NoneType"),
    ("dict", lambda: {"ch": _SECRET, "items": [_SECRET]}, "dict"),
    ("str", lambda: _SECRET, "str"),
    ("bytes", lambda: _SECRET.encode(), "bytes"),
    ("int", lambda: 987654321, "int"),
    ("generator", _generator, "generator"),
    ("deque", lambda: __import__("collections").deque([{"ch": _SECRET}]), "deque"),
    ("javalist", lambda: _JavaList([{"ch": _SECRET, "v": _SECRET}]), "_JavaList"),
]


@pytest.mark.parametrize("make,tname", [(m, t) for _, m, t in _BAD_CONTAINERS],
                         ids=[i for i, _, _ in _BAD_CONTAINERS])
def test_wrong_typed_container_logs_one_warning_with_the_type_name_and_still_returns_zeros(
        make, tname, caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    agent = _RecAgent()

    res = ingest_measurements(agent, "NODE-T", make())

    assert res == {"accepted": 0, "skipped": 0} and agent.pushed == []
    warns = _tw(caplog)
    assert len(warns) == 1
    msg = warns[0].getMessage()
    assert "items là %s" % tname in msg
    assert "'NODE-T'" in msg
    assert _SECRET not in msg and "987654321" not in msg          # type name only, never a value


def test_wrong_typed_generator_is_not_consumed_by_the_warning_path(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    gen = _generator()

    ingest_measurements(_RecAgent(), SERIAL, gen)

    assert len(_tw(caplog)) == 1
    assert next(gen) == {"ch": _SECRET, "v": _SECRET}


def test_proxy_map_items_in_a_real_list_are_counted_with_the_first_type_name(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    agent = _RecAgent()
    items = [_HashMap({"ch": _SECRET, "v": _SECRET})] * 3

    res = ingest_measurements(agent, "NODE-M", items)

    assert res == {"accepted": 0, "skipped": 0} and agent.pushed == []
    warns = _tw(caplog)
    assert len(warns) == 1
    msg = warns[0].getMessage()
    assert "3 mục không phải dict (đầu tiên là _HashMap)" in msg
    assert _SECRET not in msg


def test_mixed_batch_still_accepts_the_valid_items_and_warns_once_about_the_rest(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    agent = _RecAgent()
    items = ["junk", 5, {"ch": "a", "v": 1}, None, {"ch": "b", "v": 2}]

    res = ingest_measurements(agent, SERIAL, items)

    assert res == {"accepted": 2, "skipped": 0}
    assert [p[1] for p in agent.pushed] == ["a", "b"]
    warns = _tw(caplog)
    assert len(warns) == 1
    assert "3 mục không phải dict (đầu tiên là str)" in warns[0].getMessage()


def test_first_bad_type_is_the_first_in_list_order_not_the_most_common(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), SERIAL, [{"ch": "a"}, 7, "x", "y", "z"])

    assert "4 mục không phải dict (đầu tiên là int)" in _tw(caplog)[0].getMessage()


def test_tuple_with_non_dict_items_warns_like_a_list(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    res = ingest_measurements(_RecAgent(), SERIAL, ("x", {"ch": "a"}))

    assert res == {"accepted": 1, "skipped": 0}
    assert "1 mục không phải dict (đầu tiên là str)" in _tw(caplog)[0].getMessage()


@pytest.mark.parametrize("items", [
    [], (),
    [{"ch": "a", "v": 1}, {"ch": "b", "v": 2, "q": "ok"}],
    [{"v": 1}, {"ch": ""}, {"ch": None}, {"ch": 0}, {}],          # missing/falsy ch: still silent
    [{"ch": "a", "q": "junk"}],                                    # unusable q: quality's warning only
])
def test_valid_dict_batches_log_no_wrong_type_warning(items, caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), SERIAL, items)

    assert _tw(caplog) == []


def test_refused_items_log_no_wrong_type_warning(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(refuse_chs={"a"}), SERIAL, [{"ch": "a", "v": 1}])

    assert _tw(caplog) == []


def test_non_dict_items_past_the_cap_are_not_counted_and_do_not_warn(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    items = [{"ch": "c%d" % i} for i in range(1000)] + ["junk", 5, None]

    res = ingest_measurements(_RecAgent(), SERIAL, items)

    assert res == {"accepted": 1000, "skipped": 0}
    assert _tw(caplog) == []


def test_non_dict_count_is_limited_to_the_first_1000_items(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), SERIAL, ["x"] * 1005)

    assert "1000 mục không phải dict" in _tw(caplog)[0].getMessage()


def test_wrong_type_warning_is_throttled_to_one_per_60s_and_logs_again_afterwards(
        monkeypatch, caplog):
    now = _intake_clock(monkeypatch, 1000.0)
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), SERIAL, None)
    now[0] = 1030.0
    ingest_measurements(_RecAgent(), SERIAL, ["x"])           # other kind, same 60 s window
    now[0] = 1059.9
    ingest_measurements(_RecAgent(), SERIAL, "str")
    assert len(_tw(caplog)) == 1
    now[0] = 1060.0
    ingest_measurements(_RecAgent(), SERIAL, ["x", "y"])

    warns = _tw(caplog)
    assert len(warns) == 2
    assert "items là NoneType" in warns[0].getMessage()
    assert "2 mục không phải dict" in warns[1].getMessage()
    assert node_intake._WRONG_TYPE_LOG_EVERY_S == 60.0


def test_throttle_is_process_wide_not_per_serial(monkeypatch, caplog):
    """A hostile client picks the serial, so a per-serial key would not bound the log."""
    now = _intake_clock(monkeypatch, 5000.0)
    caplog.set_level("WARNING", logger="edge.node_intake")

    for i in range(50):
        now[0] += 0.5
        ingest_measurements(_RecAgent(), "NODE-%d" % i, None)

    assert len(_tw(caplog)) == 1


def test_wrong_type_and_unusable_q_warnings_use_separate_throttles(monkeypatch, caplog):
    _intake_clock(monkeypatch, 100.0)
    caplog.set_level("WARNING")

    ingest_measurements(_RecAgent(), SERIAL, ["junk", {"ch": "a", "q": "zz"}])

    assert len(_tw(caplog)) == 1                      # edge.node_intake
    assert len(_warns(caplog)) == 1                   # edge.node_api (quality)


def test_serial_with_control_chars_is_logged_with_repr_so_it_cannot_forge_log_lines(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), "NODE1\nFAKE 2026 ERROR forged line\r\x1b[31m", None)

    msg = _tw(caplog)[0].getMessage()
    assert "\n" not in msg and "\r" not in msg and "\x1b" not in msg
    assert "NODE1" in msg and "\\n" in msg and "\\x1b" in msg


def test_wrong_type_warning_text_names_the_cause_and_carries_no_payload_value(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    ingest_measurements(_RecAgent(), SERIAL, [{"ch": "a", "v": _SECRET}, _SECRET,
                                              _HashMap({"v": _SECRET, "s": _SECRET})])

    msg = _tw(caplog)[0].getMessage()
    assert "list/tuple Python thật" in msg and "dict Python thật" in msg and "60" in msg
    assert _SECRET not in msg


def test_http_route_with_junk_non_dict_items_keeps_its_body_and_logs_one_warning(caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")
    agent = _RecAgent()

    body = _http(agent, ["junk", 5, None, [1], {"ch": "a", "v": 1}, {"ch": "b", "v": 2}])

    assert body == {"ok": True, "accepted": 2}
    assert [p[1] for p in agent.pushed] == ["a", "b"]
    assert len(_tw(caplog)) == 1
    assert "4 mục không phải dict (đầu tiên là str)" in _tw(caplog)[0].getMessage()


def test_http_route_non_list_items_still_never_reaches_the_core_so_no_wrong_type_warning(
        caplog):
    caplog.set_level("WARNING", logger="edge.node_intake")

    resp = _client(_RecAgent()).post("/node/v1/measurements", headers={"X-Device-Serial": SERIAL},
                                     json={"items": "x"})

    assert resp.json() == {"ok": False, "error": "items phải là list"}
    assert _tw(caplog) == []


def test_state_leak_guard_part_1_sets_both_throttles_by_logging():
    ingest_measurements(_RecAgent(), SERIAL, [None, {"ch": "a", "q": "zz"}])

    assert node_intake._wrong_type_logged_at != float("-inf")
    assert quality_mod._unusable_q_logged_at != float("-inf")


def test_state_leak_guard_part_2_the_autouse_fixture_reopened_both_throttles():
    """Runs right after part 1 (definition order): a leak would show up here, and as a missing
    warning in whichever test comes next."""
    assert node_intake._wrong_type_logged_at == float("-inf")
    assert quality_mod._unusable_q_logged_at == float("-inf")
