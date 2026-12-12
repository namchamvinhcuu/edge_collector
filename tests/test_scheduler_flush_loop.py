# -*- coding: utf-8 -*-
"""Regression tests cho bug "EdgeAgent._flush_loop không có try/except":
store.next_seq / store.outbox_push ném lỗi (đĩa đầy -> sqlite3.OperationalError)
làm task asyncio chết im lặng và mất cả batch khỏi RAM.

Fix: try/except theo từng serial; lỗi -> EdgeAgent._flush_requeue trả item về ĐẦU
_pending[serial] (item đến muộn nằm sau), cắt item CŨ nhất vượt
FLUSH_REQUEUE_MAX_ITEMS (đếm vào _flush_dropped), log exception tối đa 1 lần /
FLUSH_ERR_LOG_INTERVAL_S (time.monotonic).

Không dựng EdgeAgent() thật (nó mở SQLite + OdooClient): gán _flush_loop /
_flush_requeue của EdgeAgent vào _FakeAgent tối thiểu với store giả trong RAM.
`scheduler.asyncio` được thay bằng namespace chỉ có `sleep` giả (KHÔNG ngủ thật;
mỗi lần gọi = 1 nhịp, gọi hook on_tick, nhường event loop bằng sleep(0) thật),
`scheduler.time` bằng đồng hồ monotonic giả. Chỉ phạm vi module scheduler."""
import asyncio
import logging
import sqlite3
from types import SimpleNamespace

import pytest

from edge_collector import scheduler
from edge_collector.config import settings
from edge_collector.scheduler import EdgeAgent

pytestmark = pytest.mark.anyio

_REAL_SLEEP = asyncio.sleep          # lấy TRƯỚC khi patch


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _disk_full():
    return sqlite3.OperationalError("database or disk is full")


# ----------------------------------------------------------------------
# Giàn dựng
# ----------------------------------------------------------------------
class _FakeStore:
    """Thay Store: seq riêng theo serial, outbox là list in-RAM; lỗi bơm theo
    serial. Lỗi được ném TRƯỚC khi đổi trạng thái (giống SQLite rollback)."""

    def __init__(self):
        self.rows = []                     # (serial, bid, seq, payload)
        self.seqs = {}
        self.push_fail = set()             # serial -> outbox_push ném lỗi
        self.seq_fail = set()              # serial -> next_seq ném lỗi
        self.push_hook = None              # gọi trong outbox_push khi đang lỗi
        self.push_error = None             # BaseException tuỳ chọn thay _disk_full
        self.calls = []                    # ("next_seq"|"push", serial)
        self.fail_nth_push = {}            # serial -> {n} : lần gọi outbox_push thứ n (đếm theo serial, từ 1) lỗi
        self._push_n = {}

    def next_seq(self, serial):
        self.calls.append(("next_seq", serial))
        if serial in self.seq_fail:
            raise _disk_full()
        self.seqs[serial] = self.seqs.get(serial, 0) + 1
        return self.seqs[serial]

    def outbox_push(self, serial, bid, seq, payload, max_rows=0):
        self.calls.append(("push", serial))
        self._push_n[serial] = self._push_n.get(serial, 0) + 1
        if self._push_n[serial] in self.fail_nth_push.get(serial, ()):
            raise _disk_full()
        if serial in self.push_fail:
            if self.push_hook:
                self.push_hook(serial)
            raise self.push_error if self.push_error is not None else _disk_full()
        self.rows.append((serial, bid, seq, payload))
        return len(self.rows)

    def rows_of(self, serial):
        return [r for r in self.rows if r[0] == serial]


class _FakeAgent:
    _flush_loop = EdgeAgent._flush_loop
    # getattr: trên code TRƯỚC fix (không có _flush_requeue) test vẫn chạy và đỏ
    # đúng lý do (vòng chết / mất item), thay vì lỗi collect.
    _flush_requeue = getattr(EdgeAgent, "_flush_requeue", None)

    def __init__(self):
        self.store = _FakeStore()
        self._pending = {}
        self._boot_id = "boot-1"
        self._stopping = asyncio.Event()
        self._flush_err_logged_at = None
        self._flush_dropped = 0


class _Rig:
    """Chạy _flush_loop đúng `ticks` nhịp rồi tự dừng (qua _stopping)."""

    def __init__(self, monkeypatch, ticks, on_tick=None, clock=None):
        self.agent = _FakeAgent()
        self.ticks = ticks
        self.tick = 0
        self.on_tick = on_tick             # on_tick(tick_no) chạy TRƯỚC khi vòng xử lý nhịp đó
        self.now = 1000.0
        self.sleeps = []
        monkeypatch.setattr(settings, "submit_interval_s", 0.25)
        monkeypatch.setattr(settings, "outbox_max_rows", 0)
        monkeypatch.setattr(scheduler, "asyncio", SimpleNamespace(sleep=self._sleep))
        monkeypatch.setattr(scheduler, "time", SimpleNamespace(monotonic=lambda: self.now))

    async def _sleep(self, delay):
        self.tick += 1
        self.sleeps.append(delay)
        if self.on_tick:
            self.on_tick(self.tick)
        if self.tick >= self.ticks:
            self.agent._stopping.set()     # vòng xử lý nhịp này rồi thoát
        await _REAL_SLEEP(0)

    async def run(self):
        task = asyncio.ensure_future(self.agent._flush_loop())
        self.task = task
        await asyncio.wait_for(task, timeout=5)   # ném lại nếu vòng chết vì exception


def _add(agent, serial, *values):
    agent._pending.setdefault(serial, []).extend({"v": v} for v in values)


def _vals(items):
    return [i["v"] for i in items]


def _errors(caplog):
    return [r for r in caplog.records
            if r.name == "edge.scheduler" and r.levelno == logging.ERROR]


# ======================================================================
# 1. Happy path
# ======================================================================
async def test_happy_path_pending_becomes_outbox_rows_with_increasing_seq(monkeypatch):
    rig = _Rig(monkeypatch, ticks=3)
    a = rig.agent
    _add(a, "A", 1, 2)
    _add(a, "B", 10)

    def on_tick(n):
        if n == 2:
            _add(a, "A", 3)
    rig.on_tick = on_tick

    await rig.run()

    assert a.store.rows_of("A") == [
        ("A", "boot-1", 1, {"items": [{"v": 1}, {"v": 2}]}),
        ("A", "boot-1", 2, {"items": [{"v": 3}]}),
    ]
    assert a.store.rows_of("B") == [("B", "boot-1", 1, {"items": [{"v": 10}]})]
    assert a._pending == {}
    assert a._flush_dropped == 0
    assert rig.sleeps == [0.25, 0.25, 0.25]


async def test_empty_pending_pushes_nothing(monkeypatch):
    rig = _Rig(monkeypatch, ticks=2)

    await rig.run()

    assert rig.agent.store.calls == []


# ======================================================================
# 2. Một serial lỗi không chặn serial khác, vòng không chết
# ======================================================================
async def test_push_failure_for_one_serial_does_not_stop_the_other_serial(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1, 2)
    _add(a, "B", 10, 11)
    _add(a, "C", 20)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    # B và C (đứng SAU A trong dict -> chứng minh vòng for tiếp tục) đã vào outbox
    assert [r[0] for r in a.store.rows] == ["B", "C"]
    assert a.store.rows_of("B")[0][3] == {"items": [{"v": 10}, {"v": 11}]}
    # A còn nguyên trong RAM
    assert _vals(a._pending["A"]) == [1, 2]
    assert "B" not in a._pending and "C" not in a._pending


async def test_loop_survives_failure_and_keeps_running_to_next_tick(monkeypatch, caplog):
    seen = {}

    def on_tick(n):
        if n == 2:
            seen["done_after_failed_tick"] = rig.task.done()   # tick 1 đã lỗi
            _add(rig.agent, "B", 99)

    rig = _Rig(monkeypatch, ticks=3, on_tick=on_tick)
    rig.agent.store.push_fail = {"A"}
    _add(rig.agent, "A", 1)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert seen["done_after_failed_tick"] is False
    assert rig.task.exception() is None and not rig.task.cancelled()
    assert rig.tick == 3                                     # đi hết 3 nhịp
    assert rig.agent.store.rows_of("B")[0][3] == {"items": [{"v": 99}]}   # nhịp 2 vẫn chạy


# ======================================================================
# 3. Requeue: không mất, giữ thứ tự, retry nhịp sau khi store hồi phục
# ======================================================================
async def test_failed_items_requeued_in_order_and_pushed_next_tick_after_recovery(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=3)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1, 2, 3)
    # item đến MỚI trong lúc outbox_push đang lỗi (sau lần swap _pending)
    a.store.push_hook = lambda serial: _add(a, "A", 4)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    def on_tick(n):
        if n == 1:
            return
        if n == 2:
            # kết quả nhịp 1: item cũ đứng TRƯỚC item đến muộn
            assert _vals(a._pending["A"]) == [1, 2, 3, 4]
            a.store.push_fail = set()          # store hồi phục
            _add(a, "A", 5)                    # đến thêm giữa 2 nhịp
    rig.on_tick = on_tick

    await rig.run()

    pushed = a.store.rows_of("A")
    assert len(pushed) == 1
    assert pushed[0][3] == {"items": [{"v": 1}, {"v": 2}, {"v": 3}, {"v": 4}, {"v": 5}]}
    assert a._pending == {}
    assert a._flush_dropped == 0


async def test_requeue_keeps_old_items_before_new_ones_after_repeated_failures(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=3)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1, 2)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")
    snapshots = []

    def on_tick(n):
        if n > 1:
            snapshots.append(_vals(a._pending["A"]))
        _add(a, "A", 10 * n)
    rig.on_tick = on_tick

    await rig.run()

    # đầu nhịp 2: [1,2] (+ 10 vừa thêm ở nhịp 1 sau on_tick) ; đầu nhịp 3 tiếp tục dồn
    assert snapshots == [[1, 2, 10], [1, 2, 10, 20]]
    assert _vals(a._pending["A"]) == [1, 2, 10, 20, 30]
    assert a.store.rows == []


# ======================================================================
# 4. next_seq lỗi xử lý giống hệt
# ======================================================================
async def test_next_seq_failure_is_handled_like_push_failure(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=2)
    a = rig.agent
    a.store.seq_fail = {"A"}
    _add(a, "A", 1, 2)
    _add(a, "B", 10)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    def on_tick(n):
        if n == 2:
            assert _vals(a._pending["A"]) == [1, 2]
            a.store.seq_fail = set()
    rig.on_tick = on_tick

    await rig.run()

    assert rig.task.exception() is None
    assert a.store.rows_of("B") == [("B", "boot-1", 1, {"items": [{"v": 10}]})]
    # next_seq lỗi nên outbox_push KHÔNG được gọi cho A ở nhịp 1; nhịp 2 mới đẩy
    assert a.store.rows_of("A") == [("A", "boot-1", 1, {"items": [{"v": 1}, {"v": 2}]})]
    assert a._pending == {}
    assert len(_errors(caplog)) == 1


# ======================================================================
# 5. Trần số item giữ lại
# ======================================================================
async def test_requeue_cap_drops_oldest_keeps_newest_and_counts(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_REQUEUE_MAX_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1, 2, 3, 4, 5)
    _add(a, "B", 10)                       # serial khác trong cùng batch
    a.store.push_fail = {"A"}
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert _vals(a._pending["A"]) == [3, 4, 5]          # bỏ 1,2 (cũ nhất)
    assert a._flush_dropped == 2
    assert a.store.rows_of("B")[0][3] == {"items": [{"v": 10}]}


async def test_requeue_cap_counts_cumulatively_and_includes_late_arrivals(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_REQUEUE_MAX_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=2)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1, 2, 3)                   # đúng bằng trần -> không bỏ gì
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    def on_tick(n):
        if n == 2:
            assert _vals(a._pending["A"]) == [1, 2, 3] and a._flush_dropped == 0
            _add(a, "A", 4)
    rig.on_tick = on_tick

    await rig.run()

    assert _vals(a._pending["A"]) == [2, 3, 4]
    assert a._flush_dropped == 1


# ======================================================================
# 6. Rate-limit log
# ======================================================================
async def test_error_log_rate_limited_to_one_per_interval_with_traceback(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_ERR_LOG_INTERVAL_S", 10.0, raising=False)
    clock = {1: 100.0, 2: 101.0, 3: 105.0, 4: 109.999, 5: 110.0, 6: 111.0}

    def on_tick(n):
        rig.now = clock[n]
    rig = _Rig(monkeypatch, ticks=6, on_tick=on_tick)
    a = rig.agent
    a.store.push_fail = {"A"}
    _add(a, "A", 1)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    errs = _errors(caplog)
    # tick1 (t=100) log ; tick2-4 (<110) im ; tick5 (t=110 = đúng interval) log ; tick6 im
    assert len(errs) == 2
    for r in errs:
        assert r.exc_info is not None
        assert r.exc_info[0] is sqlite3.OperationalError
        assert "A" in r.getMessage()
    assert a._flush_err_logged_at == 110.0


async def test_two_serials_failing_in_one_tick_log_once(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.push_fail = {"A", "B"}
    _add(a, "A", 1)
    _add(a, "B", 2)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert len(_errors(caplog)) == 1
    assert set(a._pending) == {"A", "B"}                 # cả hai vẫn được giữ lại


async def test_no_error_log_when_store_is_healthy(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=2)
    _add(rig.agent, "A", 1)
    caplog.set_level(logging.DEBUG, logger="edge.scheduler")

    await rig.run()

    assert _errors(caplog) == []
    assert rig.agent._flush_err_logged_at is None


# ======================================================================
# 7. Dừng / huỷ sạch
# ======================================================================
async def test_stop_event_ends_loop_cleanly_even_while_failing(monkeypatch, caplog):
    rig = _Rig(monkeypatch, ticks=2)
    rig.agent.store.push_fail = {"A"}
    _add(rig.agent, "A", 1)
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert rig.task.done() and rig.task.exception() is None
    assert rig.tick == 2


async def test_cancellation_while_sleeping_ends_task_cancelled(monkeypatch):
    agent = _FakeAgent()
    started = asyncio.Event()

    async def blocking_sleep(delay):
        started.set()
        await asyncio.Event().wait()          # chờ mãi tới khi bị cancel

    monkeypatch.setattr(scheduler, "asyncio", SimpleNamespace(sleep=blocking_sleep))
    task = asyncio.ensure_future(agent._flush_loop())
    await started.wait()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert task.cancelled()


async def test_cancelled_error_inside_push_is_not_swallowed(monkeypatch):
    rig = _Rig(monkeypatch, ticks=5)
    a = rig.agent
    a.store.push_fail = {"A"}
    a.store.push_error = asyncio.CancelledError()
    _add(a, "A", 1)

    with pytest.raises(asyncio.CancelledError):
        await rig.run()

    assert rig.tick == 1                       # không lặp tiếp sau khi bị huỷ


# ======================================================================
# 8. Chia mẻ FLUSH_CHUNK_ITEMS (round 2): mỗi mẻ = 1 next_seq + 1 outbox_push;
#    lỗi ở mẻ i -> chỉ trả items[start:] (mẻ lỗi + các mẻ sau), mẻ đã ghi KHÔNG
#    trả lại (không trùng), bỏ các mẻ còn lại của serial đó (không đảo thứ tự).
# ======================================================================
def _row_vals(store, serial):
    """Danh sách value theo từng dòng outbox của serial, đúng thứ tự ghi."""
    return [[i["v"] for i in r[3]["items"]] for r in store.rows_of(serial)]


async def test_chunking_splits_into_rows_of_at_most_chunk_size_in_order_with_increasing_seq(monkeypatch):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    _add(a, "A", *range(1, 9))             # 8 item -> ceil(8/3) = 3 dòng: 3,3,2

    await rig.run()

    assert _row_vals(a.store, "A") == [[1, 2, 3], [4, 5, 6], [7, 8]]
    assert [r[2] for r in a.store.rows_of("A")] == [1, 2, 3]
    assert a._pending == {}


async def test_batch_of_exactly_chunk_size_is_one_row(monkeypatch):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    _add(rig.agent, "A", 1, 2, 3)

    await rig.run()

    assert _row_vals(rig.agent.store, "A") == [[1, 2, 3]]


async def test_batch_of_chunk_size_plus_one_is_two_rows(monkeypatch):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    _add(rig.agent, "A", 1, 2, 3, 4)

    await rig.run()

    assert _row_vals(rig.agent.store, "A") == [[1, 2, 3], [4]]


async def test_failure_at_chunk_2_of_4_requeues_only_unwritten_items_no_duplicates_after_recovery(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=2)
    a = rig.agent
    a.store.fail_nth_push = {"A": {2}}     # chỉ lần push thứ 2 (mẻ 2/4) lỗi, sau đó hồi phục
    _add(a, "A", *range(1, 11))            # 10 item -> mẻ [1-3][4-6][7-9][10]
    caplog.set_level(logging.ERROR, logger="edge.scheduler")
    seen = {}

    def on_tick(n):
        if n == 2:
            # sau nhịp 1: mẻ 1 đã ghi 1 lần, KHÔNG nằm trong _pending; mẻ 2-4 theo đúng thứ tự
            seen["rows_after_tick1"] = _row_vals(a.store, "A")
            seen["pending_after_tick1"] = _vals(a._pending["A"])
    rig.on_tick = on_tick

    await rig.run()

    assert seen["rows_after_tick1"] == [[1, 2, 3]]
    assert seen["pending_after_tick1"] == [4, 5, 6, 7, 8, 9, 10]
    # nhịp 2: các mẻ 2-4 được ghi lại, không trùng mẻ 1, không mất, đúng thứ tự
    assert _row_vals(a.store, "A") == [[1, 2, 3], [4, 5, 6], [7, 8, 9], [10]]
    flat = [v for row in _row_vals(a.store, "A") for v in row]
    assert flat == list(range(1, 11))
    seqs = [r[2] for r in a.store.rows_of("A")]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)
    assert a._pending == {}
    assert a._flush_dropped == 0
    assert len(_errors(caplog)) == 1


async def test_failure_stops_remaining_chunks_of_that_serial_in_the_same_tick(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.fail_nth_push = {"A": {2}}     # chỉ mẻ 2 lỗi; mẻ 3,4 NẾU được thử sẽ thành công
    _add(a, "A", *range(1, 11))
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    # không được ghi mẻ 3/4 vượt qua mẻ 2 lỗi (sẽ đảo thứ tự / trùng khi retry)
    assert _row_vals(a.store, "A") == [[1, 2, 3]]
    assert [c for c in a.store.calls if c == ("push", "A")] == [("push", "A")] * 2
    assert _vals(a._pending["A"]) == [4, 5, 6, 7, 8, 9, 10]


async def test_chunk_failure_keeps_late_arrivals_behind_requeued_items(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=2)
    a = rig.agent
    a.store.fail_nth_push = {"A": {2}}
    a.store.push_hook = None
    _add(a, "A", *range(1, 8))             # [1-3][4-6][7]
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    def on_tick(n):
        if n == 2:
            _add(a, "A", 8)                # đến giữa 2 nhịp
    rig.on_tick = on_tick

    await rig.run()

    assert [v for row in _row_vals(a.store, "A") for v in row] == [1, 2, 3, 4, 5, 6, 7, 8]
    assert _row_vals(a.store, "A")[0] == [1, 2, 3]
    assert a._pending == {}


async def test_chunk_failure_in_one_serial_does_not_stop_other_serial_chunks(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.fail_nth_push = {"A": {2}}
    _add(a, "A", *range(1, 8))             # mẻ 2 lỗi
    _add(a, "B", *range(10, 17))           # 7 item -> 3 mẻ, đều phải ghi
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert _row_vals(a.store, "A") == [[1, 2, 3]]
    assert _vals(a._pending["A"]) == [4, 5, 6, 7]
    assert _row_vals(a.store, "B") == [[10, 11, 12], [13, 14, 15], [16]]
    assert "B" not in a._pending


async def test_failure_at_first_chunk_requeues_everything_and_failure_at_last_chunk_requeues_only_last(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=1)
    a = rig.agent
    a.store.fail_nth_push = {"A": {1}, "B": {3}}
    _add(a, "A", *range(1, 8))             # mẻ 1 lỗi -> trả cả 7
    _add(a, "B", *range(1, 8))             # mẻ 3/3 lỗi -> trả [7]
    caplog.set_level(logging.ERROR, logger="edge.scheduler")

    await rig.run()

    assert a.store.rows_of("A") == []
    assert _vals(a._pending["A"]) == [1, 2, 3, 4, 5, 6, 7]
    assert _row_vals(a.store, "B") == [[1, 2, 3], [4, 5, 6]]
    assert _vals(a._pending["B"]) == [7]


async def test_chunk_next_seq_failure_requeues_from_that_chunk(monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "FLUSH_CHUNK_ITEMS", 3, raising=False)
    rig = _Rig(monkeypatch, ticks=2)
    a = rig.agent
    _add(a, "A", *range(1, 8))
    caplog.set_level(logging.ERROR, logger="edge.scheduler")
    orig = a.store.next_seq
    state = {"n": 0}

    def flaky_next_seq(serial):
        state["n"] += 1
        if state["n"] == 2:                # next_seq của mẻ 2 lỗi, lần sau hồi phục
            raise _disk_full()
        return orig(serial)
    a.store.next_seq = flaky_next_seq

    await rig.run()

    assert _row_vals(a.store, "A") == [[1, 2, 3], [4, 5, 6], [7]]
    assert a._pending == {}
