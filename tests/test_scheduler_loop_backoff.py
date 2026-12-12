# -*- coding: utf-8 -*-
"""Test acm-edge-upgrade step 4: backoff có jitter cho EdgeAgent._hello_loop /
_config_loop khi Main lỗi TẠM THỜI (scheduler._is_transient_failure,
scheduler._next_delay, EdgeAgent._loop_sleep).

Cùng tinh thần tests/test_scheduler.py: KHÔNG dựng EdgeAgent() thật, gán thẳng
_hello_loop/_config_loop/_loop_sleep của EdgeAgent vào _FakeAgent tối thiểu;
chạy bằng @pytest.mark.anyio (không có pytest-asyncio).

`asyncio.sleep` KHÔNG ngủ thật: test thay `scheduler.asyncio` bằng namespace chỉ
có `sleep` giả (ghi mọi lần ngủ theo tên task, chỉ nhường event loop bằng
sleep(0) thật). Chỉ phạm vi module scheduler -> không đụng runner của anyio.

Lưu ý `_next_delay(..., uniform=random.uniform)` buộc `random.uniform` ở thời
điểm DEFINE hàm, nên patch `random.uniform` KHÔNG có tác dụng; test xác định hoá
jitter bằng cách thay `_next_delay.__defaults__` (đúng tham số `uniform`)."""
import asyncio
import logging
import random
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from edge_collector import scheduler
from edge_collector.config import settings
from edge_collector.odoo_client import OdooClient
from edge_collector.scheduler import (
    LOOP_BACKOFF_CAP_S,
    LOOP_BACKOFF_JITTER,
    LOOP_SLEEP_SLICE_S,
    EdgeAgent,
    _is_transient_failure,
    _next_delay,
)
from edge_collector.store import Store

pytestmark = pytest.mark.anyio

_REAL_SLEEP = asyncio.sleep          # lấy TRƯỚC khi patch, dùng để nhường event loop


@pytest.fixture
def anyio_backend():
    return "asyncio"


# ----------------------------------------------------------------------
# Kết quả Odoo giả
# ----------------------------------------------------------------------
OK = {"ok": True}
CONN = {"ok": False, "error": "boom", "unreachable": True}


def http(status):
    return {"ok": False, "error": "http %s" % status, "status_code": status}


def _fixed(u):
    """uniform giả luôn trả u (không phụ thuộc đối số)."""
    return lambda lo, hi: u


# ======================================================================
# 1. _next_delay — hàm thuần
# ======================================================================

def test_constants_match_the_agreed_contract():
    assert LOOP_BACKOFF_CAP_S == 120.0
    assert LOOP_BACKOFF_JITTER == 0.2
    assert LOOP_SLEEP_SLICE_S == 5.0


@pytest.mark.parametrize("fails", [0, -1, -50])
def test_next_delay_no_failures_returns_interval_untouched(fails):
    # uniform "độc": nếu bị gọi / áp dụng thì kết quả lệch ngay
    assert _next_delay(30, fails, uniform=_fixed(0.2)) == 30.0


@pytest.mark.parametrize("u, expected", [
    # interval=10: base = 10, 20, 40, 80, 160 ; jitter (1+u) ; cap 120 ; sàn 10
    (0.0,  [10.0, 20.0, 40.0, 80.0, 120.0, 120.0]),
    (0.2,  [12.0, 24.0, 48.0, 96.0, 120.0, 120.0]),
    (-0.2, [10.0, 16.0, 32.0, 64.0, 120.0, 120.0]),
])
def test_next_delay_progression_at_jitter_extremes(u, expected):
    got = [_next_delay(10, n, uniform=_fixed(u)) for n in range(1, 7)]

    assert got == pytest.approx(expected)


def test_next_delay_passes_the_documented_jitter_range_to_uniform():
    seen = []

    def spy(lo, hi):
        seen.append((lo, hi))
        return 0.0

    _next_delay(10, 2, uniform=spy)

    assert seen == [(-0.2, 0.2)]


@pytest.mark.parametrize("fails", [1, 2, 3, 4, 5, 8, 20, 1000])
@pytest.mark.parametrize("u", [-0.2, 0.0, 0.2])
def test_next_delay_cap_applies_after_jitter(fails, u):
    got = _next_delay(30, fails, uniform=_fixed(u))

    assert got <= LOOP_BACKOFF_CAP_S


def test_next_delay_cap_is_exactly_120_even_with_max_positive_jitter():
    # 60*2^(3-1)=240 -> capped; nếu cap chỉ áp TRƯỚC jitter thì ra 120*1.2=144
    assert _next_delay(60, 3, uniform=_fixed(0.2)) == 120.0
    # base 100 *1.2 = 120 đúng sát trần; base 110*1.2=132 -> 120
    assert _next_delay(110, 1, uniform=_fixed(0.2)) == 120.0
    assert _next_delay(100, 1, uniform=_fixed(0.2)) == pytest.approx(120.0)


@pytest.mark.parametrize("interval", [1, 5, 10, 30, 60, 119])
@pytest.mark.parametrize("fails", [1, 2, 3, 7, 50])
def test_next_delay_never_below_interval_even_with_negative_jitter(interval, fails):
    got = _next_delay(interval, fails, uniform=_fixed(-0.2))

    assert got >= interval


def test_next_delay_negative_jitter_on_first_failure_is_floored_to_interval():
    # 10 * 0.8 = 8 < 10 -> phải về đúng 10
    assert _next_delay(10, 1, uniform=_fixed(-0.2)) == 10.0


@pytest.mark.parametrize("fails", [1, 2, 5, 1000])
@pytest.mark.parametrize("u", [-0.2, 0.0, 0.2])
def test_next_delay_interval_above_cap_stays_interval(fails, u):
    assert _next_delay(300, fails, uniform=_fixed(u)) == 300.0


def test_next_delay_interval_exactly_at_cap_stays_at_cap():
    assert _next_delay(120, 4, uniform=_fixed(0.2)) == 120.0


def test_next_delay_huge_fail_count_does_not_overflow_or_raise():
    got = _next_delay(30, 1000, uniform=_fixed(0.2))

    assert got == 120.0
    assert _next_delay(30, 10 ** 9, uniform=_fixed(-0.2)) == 120.0


def test_next_delay_is_monotonic_non_decreasing_without_jitter():
    seq = [_next_delay(7, n, uniform=_fixed(0.0)) for n in range(0, 15)]

    assert seq == sorted(seq)
    assert seq[0] == 7.0 and seq[-1] == 120.0


def test_next_delay_with_default_random_uniform_stays_within_bounds():
    for fails in (1, 2, 3, 4, 10):
        for _ in range(200):
            got = _next_delay(10, fails)
            base = 10 * 2 ** (fails - 1)
            assert max(10.0, min(base * 0.8, 120.0)) <= got <= min(base * 1.2, 120.0)
            assert 10.0 <= got <= 120.0


def test_next_delay_default_uniform_really_varies():
    values = {_next_delay(10, 3) for _ in range(50)}

    assert len(values) > 1                      # có jitter thật, không cố định


# ======================================================================
# 2. _is_transient_failure — bảng quyết định
# ======================================================================

@pytest.mark.parametrize("res, expected", [
    ({"ok": True}, False),
    ({"ok": True, "unreachable": True}, False),             # ok thắng mọi marker
    ({"ok": True, "status_code": 503}, False),
    ({"ok": False, "unreachable": True}, True),
    ({"ok": False, "error": "x", "unreachable": True}, True),
    ({"ok": False, "status_code": 429}, True),
    ({"ok": False, "status_code": 500}, True),
    ({"ok": False, "status_code": 502}, True),
    ({"ok": False, "status_code": 503}, True),
    ({"ok": False, "status_code": 599}, True),
    ({"ok": False, "status_code": 499}, False),
    ({"ok": False, "status_code": 401}, False),
    ({"ok": False, "status_code": 403}, False),
    ({"ok": False, "status_code": 404}, False),
    ({"ok": False, "status_code": 400}, False),
    ({"ok": False, "status_code": 422}, False),
    ({"ok": False, "status_code": 302}, False),
    # HTTP 200 nhưng ok=false: không status_code, không unreachable
    ({"ok": False, "error": "bad edge code"}, False),
    ({"ok": False}, False),
    ({}, False),
    # status_code không phải int
    ({"ok": False, "status_code": "503"}, False),
    ({"ok": False, "status_code": None}, False),
    ({"ok": False, "status_code": 503.0}, False),
    ({"ok": False, "status_code": [503]}, False),
    # unreachable falsy
    ({"ok": False, "unreachable": False}, False),
    ({"ok": False, "unreachable": None}, False),
])
def test_is_transient_failure_table(res, expected):
    assert _is_transient_failure(res) is expected


# ======================================================================
# 3. Giàn dựng cho _hello_loop / _config_loop
# ======================================================================

class _Script:
    """Kết quả scripted theo từng lần gọi; hết script thì lặp phần tử cuối."""

    def __init__(self, items):
        self.items = list(items)
        self.n = 0

    def next(self):
        item = self.items[min(self.n, len(self.items) - 1)]
        self.n += 1
        return item

    @property
    def done(self):
        return self.n >= len(self.items)


class _PerTaskStop:
    """Thay asyncio.Event cho `_stopping`: mỗi vòng dừng riêng khi script của nó
    hết (để chạy hello + config đồng thời trên CÙNG một agent mà vòng xong
    trước không lặp thêm vòng thừa)."""

    def __init__(self, rig):
        self.rig = rig

    def is_set(self):
        return self.rig.scripts[asyncio.current_task().get_name()].done

    def set(self):
        pass


class _FakeAgent:
    _hello_loop = EdgeAgent._hello_loop
    _config_loop = EdgeAgent._config_loop
    _loop_sleep = EdgeAgent._loop_sleep

    def __init__(self, odoo):
        self.odoo = odoo
        self.store = Mock(outbox_count=Mock(return_value=0), kv_set=Mock())
        self.manager = Mock(status_rows=Mock(return_value=[]), apply_config=AsyncMock())
        self._stopping = asyncio.Event()
        self._pending_rev = None
        self._pending_rev_since = 0.0

    def _mqtt_connected(self):
        return False


class _Rig:
    """Dựng agent giả + odoo giả scripted + sleep giả; ghi sự kiện theo task."""

    def __init__(self, monkeypatch, *, hello=(OK,), pull=(OK,), status=(OK,),
                 hello_interval=10, config_interval=13, u=0.0, on_call=None, on_sleep=None):
        self.events = []                          # (task_name, "call"|"sleep", value)
        self.scripts = {"hello": _Script(hello), "config": _Script(pull)}
        self.status = _Script(status)
        self.on_call = on_call
        self.on_sleep = on_sleep
        self.monkeypatch = monkeypatch

        odoo = SimpleNamespace(hello=self._hello, pull_config=self._pull,
                               source_status=self._status)
        self.agent = _FakeAgent(odoo)
        self.agent._stopping = _PerTaskStop(self)

        monkeypatch.setattr(settings, "hello_interval_s", hello_interval)
        monkeypatch.setattr(settings, "config_poll_interval_s", config_interval)
        monkeypatch.setattr(settings, "config_debounce_s", 0)
        monkeypatch.setattr(settings, "main_url", "http://main-a.test")
        monkeypatch.setattr(scheduler, "asyncio", SimpleNamespace(sleep=self._sleep))
        if u is not None:
            monkeypatch.setattr(scheduler._next_delay, "__defaults__", (_fixed(u),))

    # -- giả lập -------------------------------------------------------
    def _name(self):
        return asyncio.current_task().get_name()

    def _step(self, which):
        name = self._name()
        item = self.scripts[which].next()
        self.events.append((name, "call", which))
        if self.on_call:
            self.on_call(name, self.scripts[which].n)
        if isinstance(item, BaseException):
            raise item
        return item

    async def _hello(self, **kwargs):
        return self._step("hello")

    async def _pull(self):
        return self._step("config")

    async def _status(self, rows, mqtt):
        return self.status.next()

    async def _sleep(self, delay, result=None):
        name = self._name()
        self.events.append((name, "sleep", delay))
        assert len(self.events) < 3000, "vòng lặp không dừng - nghi mutant"
        if self.on_sleep:
            self.on_sleep(name, delay)
        await _REAL_SLEEP(0)

    # -- chạy ----------------------------------------------------------
    async def run(self, *which):
        tasks = []
        for w in which:
            coro = self.agent._hello_loop() if w == "hello" else self.agent._config_loop()
            tasks.append(asyncio.create_task(coro, name=w))
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)

    # -- đọc kết quả ---------------------------------------------------
    def iterations(self, name):
        """Danh sách các vòng; mỗi vòng = list các lần ngủ sau lần gọi Odoo đó."""
        out = []
        for task, kind, value in self.events:
            if task != name:
                continue
            if kind == "call":
                out.append([])
            else:
                out[-1].append(value)
        return out

    def sleeps(self, name):
        return [v for t, k, v in self.events if t == name and k == "sleep"]

    def calls(self, name):
        return sum(1 for t, k, _ in self.events if t == name and k == "call")


LOOPS = ["hello", "config"]


def _plain(interval):
    return [float(interval)]


def _sliced(total, slice_s=5.0):
    out, remaining = [], float(total)
    while remaining > 1e-9:
        out.append(min(remaining, slice_s))
        remaining -= slice_s
    return out


def _sums(iterations):
    return [pytest.approx(sum(x)) for x in iterations]


# ======================================================================
# 4. Vòng lặp: lỗi tạm thời -> lùi dần
# ======================================================================

@pytest.mark.parametrize("loop", LOOPS)
async def test_connection_errors_grow_delay_then_success_resets_to_plain_interval(monkeypatch, loop):
    script = [CONN, CONN, CONN, OK]
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": script})

    await rig.run(loop)

    it = rig.iterations(loop)
    interval = 10 if loop == "hello" else 13
    assert len(it) == 4
    # u=0 -> 1*interval, 2*interval, 4*interval (đều dưới trần 120), ngủ từng lát <=5s
    assert it[0] == pytest.approx(_sliced(interval))
    assert it[1] == pytest.approx(_sliced(interval * 2))
    assert it[2] == pytest.approx(_sliced(interval * 4))
    # thành công: đúng MỘT lần sleep(interval), không chia lát
    assert it[3] == [float(interval)]


@pytest.mark.parametrize("loop", LOOPS)
@pytest.mark.parametrize("u, mults", [(0.2, [1.2, 2.4, 4.8]), (-0.2, [1.0, 1.6, 3.2])])
async def test_backoff_growth_stays_within_jitter_bounds(monkeypatch, loop, u, mults):
    rig = _Rig(monkeypatch, u=u, **{"hello" if loop == "hello" else "pull": [CONN, CONN, CONN]})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    totals = [sum(x) for x in rig.iterations(loop)]
    assert totals == pytest.approx([interval * m for m in mults])


@pytest.mark.parametrize("loop", LOOPS)
async def test_real_random_jitter_keeps_each_delay_in_bounds(monkeypatch, loop):
    rig = _Rig(monkeypatch, u=None, **{"hello" if loop == "hello" else "pull": [CONN] * 5})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    for k, its in enumerate(rig.iterations(loop), start=1):
        total = sum(its)
        base = interval * 2 ** (k - 1)
        assert max(interval, min(base * 0.8, 120)) - 1e-6 <= total <= min(base * 1.2, 120) + 1e-6
        assert interval - 1e-6 <= total <= 120 + 1e-6


@pytest.mark.parametrize("loop", LOOPS)
@pytest.mark.parametrize("failure", [http(429), http(503), http(500), http(502)])
async def test_http_429_and_5xx_grow(monkeypatch, loop, failure):
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": [failure] * 3})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    assert [sum(x) for x in rig.iterations(loop)] == pytest.approx(
        [interval, interval * 2, interval * 4])
    assert all(len(x) > 1 for x in rig.iterations(loop))        # lát, không phải sleep đơn


@pytest.mark.parametrize("loop", LOOPS)
async def test_delay_is_capped_at_120_with_max_jitter_and_stays_there(monkeypatch, loop):
    rig = _Rig(monkeypatch, u=0.2, **{"hello" if loop == "hello" else "pull": [CONN] * 9})

    await rig.run(loop)

    totals = [sum(x) for x in rig.iterations(loop)]
    assert max(totals) == pytest.approx(120.0)
    assert totals[-1] == pytest.approx(120.0) and totals[-2] == pytest.approx(120.0)


@pytest.mark.parametrize("loop", LOOPS)
@pytest.mark.parametrize("failure", [http(401), http(403), http(404), http(400), http(422),
                                     {"ok": False, "error": "bad code"}])
async def test_non_transient_failures_keep_plain_interval_every_time(monkeypatch, loop, failure):
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": [failure] * 5})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    its = rig.iterations(loop)
    assert its == [[float(interval)]] * 5                     # đơn lẻ, không lát, không giãn


@pytest.mark.parametrize("loop", LOOPS)
async def test_mixed_transient_transient_401_resets_counter(monkeypatch, loop):
    script = [CONN, CONN, http(401), CONN, CONN]
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": script})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    its = rig.iterations(loop)
    assert [sum(x) for x in its] == pytest.approx(
        [interval, interval * 2, interval, interval, interval * 2])
    assert its[2] == [float(interval)]                        # nhịp thường
    assert len(its[3]) > 1                                    # lỗi đầu tiên sau reset = lùi bậc 1


@pytest.mark.parametrize("loop", LOOPS)
async def test_success_in_the_middle_resets_counter(monkeypatch, loop):
    script = [CONN, CONN, CONN, OK, CONN]
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": script})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    assert [sum(x) for x in rig.iterations(loop)] == pytest.approx(
        [interval, interval * 2, interval * 4, interval, interval])


# ======================================================================
# 5. Ngủ từng lát + dừng sớm khi main_url đổi
# ======================================================================

@pytest.mark.parametrize("loop", LOOPS)
async def test_sliced_sleeps_never_exceed_5s_and_sum_to_delay(monkeypatch, loop):
    rig = _Rig(monkeypatch, u=0.2, hello_interval=7, config_interval=7,
               **{"hello" if loop == "hello" else "pull": [CONN] * 4})

    await rig.run(loop)

    for k, its in enumerate(rig.iterations(loop), start=1):
        expected = min(7 * 2 ** (k - 1) * 1.2, 120.0)
        assert all(0 < s <= LOOP_SLEEP_SLICE_S + 1e-9 for s in its)
        assert sum(its) == pytest.approx(expected)
        assert its == pytest.approx(_sliced(expected))


async def test_delay_not_a_multiple_of_slice_ends_with_the_remainder(monkeypatch):
    rig = _Rig(monkeypatch, u=0.2, hello_interval=10, hello=[CONN, CONN, CONN])

    await rig.run("hello")

    # fails=3 -> 10*4*1.2 = 48 = 9 lát 5s + 3s
    assert rig.iterations("hello")[2] == pytest.approx([5.0] * 9 + [3.0])


@pytest.mark.parametrize("loop", LOOPS)
async def test_main_url_change_during_backoff_ends_sleep_early_and_resets_counter(monkeypatch, loop):
    state = {"slices_in_iter3": 0}

    def on_sleep(name, delay):
        # chỉ đổi URL ở vòng thứ 3 (fails=3, delay 40/52), sau lát ngủ thứ 2
        if rig.calls(loop) == 3:
            state["slices_in_iter3"] += 1
            if state["slices_in_iter3"] == 2:
                settings.main_url = "http://main-b.test"

    rig = _Rig(monkeypatch, on_sleep=on_sleep,
               **{"hello" if loop == "hello" else "pull": [CONN] * 5})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    its = rig.iterations(loop)
    assert its[2] == [5.0, 5.0]                                # dừng sớm: đúng 2 lát, không phải 8-11
    # sau reset lỗi kế tiếp lại bắt đầu ở nhịp cơ sở (không phải 8x)
    assert sum(its[3]) == pytest.approx(interval)
    assert sum(its[4]) == pytest.approx(interval * 2)


@pytest.mark.parametrize("loop", LOOPS)
async def test_main_url_unchanged_runs_the_full_backoff_sleep(monkeypatch, loop):
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": [CONN] * 3})

    await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    assert sum(rig.iterations(loop)[2]) == pytest.approx(interval * 4)


async def test_main_url_change_on_first_slice_returns_after_a_single_slice(monkeypatch):
    def on_sleep(name, delay):
        settings.main_url = "http://main-%d.test" % len(rig.events)   # luôn khác lần trước

    rig = _Rig(monkeypatch, on_sleep=on_sleep, hello=[CONN, CONN])

    await rig.run("hello")

    assert rig.iterations("hello") == [[5.0], [5.0]]          # mỗi vòng dừng sau lát đầu, fails luôn =1


async def test_loop_sleep_returns_true_only_when_url_changed(monkeypatch):
    rig = _Rig(monkeypatch)
    agent = rig.agent

    unchanged = await agent._loop_sleep(10, 2, "hello")
    rig.on_sleep = lambda n, d: setattr(settings, "main_url", "http://changed.test")
    changed = await agent._loop_sleep(10, 2, "hello")

    assert unchanged is False
    assert changed is True


# ======================================================================
# 6. Đường fails == 0, hot-reload interval
# ======================================================================

@pytest.mark.parametrize("loop, attr", [("hello", "hello_interval_s"),
                                        ("config", "config_poll_interval_s")])
async def test_success_path_sleeps_exactly_once_with_current_interval_and_picks_up_reload(
        monkeypatch, loop, attr):
    def on_call(name, n):
        if n == 2:                                            # hot-reload giữa chừng
            monkeypatch.setattr(settings, attr, 25)

    rig = _Rig(monkeypatch, hello_interval=12, config_interval=12, on_call=on_call,
               **{"hello" if loop == "hello" else "pull": [OK, OK, OK]})

    await rig.run(loop)

    # 12 không chia hết 5: nếu bị chia lát sẽ thấy [5,5,2]; đúng là 1 lần sleep(12)
    assert rig.iterations(loop) == [[12.0], [25.0], [25.0]]


@pytest.mark.parametrize("loop", LOOPS)
async def test_fails_zero_path_makes_exactly_one_sleep_call_per_iteration(monkeypatch, loop):
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": [OK] * 6})

    await rig.run(loop)

    assert len(rig.sleeps(loop)) == 6 == rig.calls(loop)


# ======================================================================
# 7. Cách ly giữa hello/config và source_status
# ======================================================================

async def test_hello_and_config_counters_are_independent(monkeypatch):
    rig = _Rig(monkeypatch, hello=[CONN] * 4, pull=[OK] * 4)

    await rig.run("hello", "config")

    assert [sum(x) for x in rig.iterations("hello")] == pytest.approx([10, 20, 40, 80])
    assert rig.iterations("config") == [[13.0]] * 4            # config chưa hề lùi


async def test_config_failing_does_not_back_off_a_healthy_hello(monkeypatch):
    rig = _Rig(monkeypatch, hello=[OK] * 4, pull=[CONN] * 4)

    await rig.run("hello", "config")

    assert rig.iterations("hello") == [[10.0]] * 4
    assert [sum(x) for x in rig.iterations("config")] == pytest.approx([13, 26, 52, 104])


async def test_both_failing_each_climbs_its_own_ladder(monkeypatch):
    rig = _Rig(monkeypatch, hello=[CONN, CONN, CONN], pull=[CONN, OK, CONN])

    await rig.run("hello", "config")

    assert [sum(x) for x in rig.iterations("hello")] == pytest.approx([10, 20, 40])
    assert [sum(x) for x in rig.iterations("config")][0] == pytest.approx(13)
    assert rig.iterations("config")[1] == [13.0]               # reset riêng của config
    assert sum(rig.iterations("config")[2]) == pytest.approx(13)


@pytest.mark.parametrize("status_result", [CONN, http(503), http(429), http(401)])
async def test_failing_source_status_does_not_escalate_hello(monkeypatch, status_result):
    rig = _Rig(monkeypatch, hello=[OK] * 5, status=[status_result])

    await rig.run("hello")

    assert rig.iterations("hello") == [[10.0]] * 5


async def test_source_status_failure_does_not_reset_or_add_to_hello_counter(monkeypatch):
    # hello lỗi tạm thời 3 lần, source_status lúc lỗi lúc ổn: chỉ hello quyết định thang
    rig = _Rig(monkeypatch, hello=[CONN, CONN, CONN], status=[OK, CONN, OK])

    await rig.run("hello")

    assert [sum(x) for x in rig.iterations("hello")] == pytest.approx([10, 20, 40])


async def test_hello_non_transient_with_source_status_unreachable_stays_plain(monkeypatch):
    rig = _Rig(monkeypatch, hello=[http(401)] * 3, status=[CONN])

    await rig.run("hello")

    assert rig.iterations("hello") == [[10.0]] * 3


# ======================================================================
# 8. Exception trong thân vòng
# ======================================================================

@pytest.mark.parametrize("loop, marker", [("hello", "lỗi trong hello_loop"),
                                          ("config", "lỗi trong config_loop")])
async def test_exception_in_body_is_logged_resets_counter_and_loop_survives(
        monkeypatch, caplog, loop, marker):
    script = [CONN, CONN, RuntimeError("kaboom"), CONN, OK]
    rig = _Rig(monkeypatch, **{"hello" if loop == "hello" else "pull": script})

    with caplog.at_level(logging.ERROR, logger="edge.scheduler"):
        await rig.run(loop)

    interval = 10 if loop == "hello" else 13
    its = rig.iterations(loop)
    assert len(its) == 5                                       # vòng lặp sống sót
    assert [sum(x) for x in its][:2] == pytest.approx([interval, interval * 2])
    assert its[2] == [float(interval)]                         # ngoại lệ = không tạm thời -> nhịp thường
    assert sum(its[3]) == pytest.approx(interval)              # bắt đầu lại từ bậc 1
    assert its[4] == [float(interval)]
    assert any(marker in r.getMessage() for r in caplog.records)


# ======================================================================
# 9. Config loop vẫn áp dụng config khi ok (không bị đường backoff làm hỏng)
# ======================================================================

async def test_config_loop_still_applies_config_on_success(monkeypatch):
    cfg = {"config_version": 7, "sources": []}
    rig = _Rig(monkeypatch, pull=[CONN, {"ok": True, "config": cfg}])

    await rig.run("config")

    rig.agent.manager.apply_config.assert_awaited_once_with(cfg)
    rig.agent.store.kv_set.assert_called_with("config_rev", 7)
    assert rig.iterations("config")[1] == [13.0]


# ======================================================================
# 10. Tích hợp OdooClient thật (MockTransport) <-> vòng lặp
# ======================================================================

def _real_odoo(tmp_path, handler):
    c = OdooClient(Store(tmp_path / "t.db"))
    c._client = httpx.AsyncClient(base_url="http://odoo.test",
                                  transport=httpx.MockTransport(handler))
    return c


async def _run_with_real_odoo(monkeypatch, tmp_path, handler, loop, n=3):
    inner = _real_odoo(tmp_path, handler)

    class _Counting:
        def __getattr__(self, name):
            return getattr(inner, name)

        async def hello(self, **kw):
            res = await inner.hello(**kw)
            self.tick()
            return res

        async def pull_config(self):
            res = await inner.pull_config()
            self.tick()
            return res

        def tick(self):
            rig.scripts[loop].next()
            rig.events.append((loop, "call", loop))

    rig = _Rig(monkeypatch)
    rig.agent.odoo = _Counting()
    rig.scripts[loop] = _Script([OK] * n)
    coro = rig.agent._hello_loop() if loop == "hello" else rig.agent._config_loop()
    await asyncio.wait_for(asyncio.create_task(coro, name=loop), timeout=10)
    return rig


@pytest.mark.parametrize("loop", LOOPS)
async def test_real_odoo_client_connection_error_triggers_backoff(monkeypatch, tmp_path, loop):
    def boom(request):
        raise httpx.ConnectError("no route", request=request)

    rig = await _run_with_real_odoo(monkeypatch, tmp_path, boom, loop)

    interval = 10 if loop == "hello" else 13
    assert [sum(x) for x in rig.iterations(loop)] == pytest.approx(
        [interval, interval * 2, interval * 4])


@pytest.mark.parametrize("loop", LOOPS)
@pytest.mark.parametrize("status", [429, 503])
async def test_real_odoo_client_http_429_503_triggers_backoff(monkeypatch, tmp_path, loop, status):
    rig = await _run_with_real_odoo(
        monkeypatch, tmp_path, lambda req: httpx.Response(status, json={}), loop)

    interval = 10 if loop == "hello" else 13
    assert [sum(x) for x in rig.iterations(loop)] == pytest.approx(
        [interval, interval * 2, interval * 4])


@pytest.mark.parametrize("loop", LOOPS)
@pytest.mark.parametrize("status", [401, 404])
async def test_real_odoo_client_http_401_404_keeps_plain_interval(monkeypatch, tmp_path, loop, status):
    rig = await _run_with_real_odoo(
        monkeypatch, tmp_path, lambda req: httpx.Response(status, json={}), loop)

    interval = 10 if loop == "hello" else 13
    assert rig.iterations(loop) == [[float(interval)]] * 3


@pytest.mark.parametrize("loop", LOOPS)
async def test_real_odoo_client_http_200_ok_false_keeps_plain_interval(monkeypatch, tmp_path, loop):
    rig = await _run_with_real_odoo(
        monkeypatch, tmp_path,
        lambda req: httpx.Response(200, json={"ok": False, "error": "edge chưa đăng ký"}), loop)

    interval = 10 if loop == "hello" else 13
    assert rig.iterations(loop) == [[float(interval)]] * 3
