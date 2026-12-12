# -*- coding: utf-8 -*-
"""Test trần outbox đo lường (task acm-edge-upgrade, Plan step 3):
Store.outbox_push(..., max_rows) + outbox_dropped() + outbox_oldest_age_s() +
bộ đếm RAM _outbox_count, EdgeAgent._flush_loop truyền settings.outbox_max_rows.

Outbox là đường dữ liệu durable-first (dòng = phép đo đang chờ Odoo), nên guard
phải chứng minh: mặc định (0) KHÔNG đổi hành vi, trần chỉ bỏ dòng CŨ NHẤT, bộ
đếm luôn khớp SELECT COUNT(*), không deadlock. Store là SQLite thật trong
tmp_path; backlog lớn được seed bằng SQL trực tiếp cho nhanh.

Phần config / /setup / odoo_client / /healthz của cùng tính năng nằm ở
test_config.py, test_settings_api.py, test_odoo_client.py, test_smt_uplink.py."""
import asyncio
import contextlib
import os
import random
import sqlite3
import subprocess
import sys
import threading
import time
import types
from pathlib import Path

import pytest

import edge_collector.store as store_mod
from edge_collector.config import settings
from edge_collector.scheduler import EdgeAgent
from edge_collector.store import OUTBOX_DROP_CHUNK, Store

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def anyio_backend():
    return "asyncio"


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------

def _db_ids(store):
    """id các dòng outbox THẬT trong SQLite (đọc qua chính kết nối của store)."""
    return [r[0] for r in store._cx.execute("SELECT id FROM outbox ORDER BY id")]


def _db_count(store):
    return store._cx.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]


def _push_many(store, n, serial="S1", max_rows=None, seq_start=1):
    ids = []
    for i in range(n):
        seq = seq_start + i
        payload = {"items": [{"n": seq}]}
        if max_rows is None:
            ids.append(store.outbox_push(serial, "boot", seq, payload))     # 4 đối số
        else:
            ids.append(store.outbox_push(serial, "boot", seq, payload, max_rows=max_rows))
    return ids


def _seed_rows(path, n):
    """Chèn n dòng outbox bằng SQL thô (không qua Store) - backlog lớn, nhanh."""
    cx = sqlite3.connect(str(path))
    cx.executescript(store_mod._SCHEMA)
    now = time.time()
    cx.executemany(
        "INSERT INTO outbox(serial, bid, seq, payload, created_at) VALUES(?,?,?,?,?)",
        [("S%d" % (i % 3), "boot", i, '{"items":[]}', now - (n - i)) for i in range(n)])
    cx.commit()
    cx.close()


def _dropped_kv_raw(store):
    row = store._cx.execute("SELECT value FROM kv WHERE key='outbox_dropped'").fetchone()
    return row[0] if row else None


# ----------------------------------------------------------------------
# cap 0 = hành vi cũ
# ----------------------------------------------------------------------

def test_cap_zero_default_keeps_everything_and_behaviour_is_unchanged(tmp_path):
    store = Store(tmp_path / "t.db")

    ids = _push_many(store, 30)                      # gọi kiểu cũ: 4 đối số

    assert ids == list(range(1, 31))                 # id AUTOINCREMENT liên tiếp
    assert _db_ids(store) == ids
    assert store.outbox_count() == 30 == _db_count(store)
    assert store.outbox_dropped() == 0
    assert _dropped_kv_raw(store) is None            # không ghi kv khi không bỏ gì
    oldest = store.outbox_oldest("S1")
    assert oldest == {"id": 1, "bid": "boot", "seq": 1, "payload": {"items": [{"n": 1}]}}


@pytest.mark.parametrize("cap", [0, -1, -5000])
def test_cap_zero_or_negative_passed_explicitly_means_unlimited(tmp_path, cap):
    store = Store(tmp_path / "t.db")

    ids = _push_many(store, 12, max_rows=cap)

    assert _db_ids(store) == ids and len(ids) == 12
    assert store.outbox_count() == 12
    assert store.outbox_dropped() == 0


def test_cap_zero_push_order_per_serial_and_delete_flow_like_before(tmp_path):
    store = Store(tmp_path / "t.db")
    a1 = store.outbox_push("A", "b", 1, {"k": 1})
    b1 = store.outbox_push("B", "b", 1, {"k": 2})
    a2 = store.outbox_push("A", "b", 2, {"k": 3})

    assert store.outbox_oldest("A")["id"] == a1
    store.outbox_delete(a1)
    assert store.outbox_oldest("A")["id"] == a2
    assert store.outbox_oldest("B")["id"] == b1
    assert store.outbox_count() == 2 == _db_count(store)
    assert store.outbox_dropped() == 0


# ----------------------------------------------------------------------
# cap N: giữ N dòng MỚI nhất
# ----------------------------------------------------------------------

def test_cap_keeps_newest_n_rows_in_id_order(tmp_path):
    store = Store(tmp_path / "t.db")

    ids = _push_many(store, 10, max_rows=4)

    assert _db_ids(store) == ids[-4:]
    assert store.outbox_count() == 4 == _db_count(store)
    assert store.outbox_dropped() == 6
    assert store.outbox_oldest("S1")["id"] == ids[-4]


def test_cap_drops_globally_oldest_rows_across_serials(tmp_path):
    store = Store(tmp_path / "t.db")
    pushed = []
    for i in range(12):                              # xen kẽ 3 serial
        serial = ("A", "B", "C")[i % 3]
        pushed.append((store.outbox_push(serial, "b", i, {"i": i}, max_rows=5), serial))

    survivors = _db_ids(store)

    assert survivors == [rid for rid, _ in pushed][-5:]           # toàn cục cũ nhất bị bỏ
    kept_serials = [s for rid, s in pushed if rid in survivors]
    assert kept_serials == [("A", "B", "C")[i % 3] for i in range(7, 12)]
    assert store.outbox_dropped() == 7
    # outbox_oldest của serial có dòng bị bỏ trỏ vào dòng sống sót cũ nhất của nó
    assert store.outbox_oldest("A")["id"] == [rid for rid, s in pushed if s == "A" and rid in survivors][0]


def test_cap_one_new_row_is_never_dropped(tmp_path):
    store = Store(tmp_path / "t.db")

    ids = _push_many(store, 6, max_rows=1)

    assert _db_ids(store) == [ids[-1]]
    assert store.outbox_count() == 1
    assert store.outbox_dropped() == 5
    assert store.outbox_oldest("S1")["id"] == ids[-1]


def test_cap_larger_than_backlog_drops_nothing(tmp_path):
    store = Store(tmp_path / "t.db")

    ids = _push_many(store, 5, max_rows=5)

    assert _db_ids(store) == ids
    assert store.outbox_dropped() == 0 and _dropped_kv_raw(store) is None


def test_outbox_dropped_exact_and_persisted_across_reopen(tmp_path):
    path = tmp_path / "t.db"
    store = Store(path)
    ids = _push_many(store, 9, max_rows=4)           # bỏ 5
    assert store.outbox_dropped() == 5
    assert _dropped_kv_raw(store) == "5"
    store._cx.close()

    again = Store(path)                              # "restart"

    assert again.outbox_dropped() == 5
    assert again.outbox_count() == 4 == _db_count(again)
    assert _db_ids(again) == ids[-4:]
    more = _push_many(again, 3, max_rows=4, seq_start=100)     # cộng dồn, không reset
    assert again.outbox_dropped() == 8
    assert again.kv_get("outbox_dropped") == 8
    assert _db_ids(again)[-3:] == more


def test_count_after_reopen_matches_table_with_cap_zero(tmp_path):
    path = tmp_path / "t.db"
    store = Store(path)
    ids = _push_many(store, 7)
    store.outbox_delete(ids[0])
    store._cx.close()

    again = Store(path)

    assert again.outbox_count() == 6 == _db_count(again)


@pytest.mark.parametrize("raw", ["garbage", "", "null", "[1, 2]", '{"a": 1}', "NaN", "1e999x",
                                 # round 2: OverflowError (Infinity/1e400) used to crash open;
                                 # a negative persisted count is clamped to 0
                                 "Infinity", "-Infinity", "1e400", "-5"])
def test_corrupted_dropped_value_at_open_resets_to_zero_without_crash(tmp_path, raw):
    path = tmp_path / "t.db"
    store = Store(path)
    store._cx.execute("INSERT INTO kv(key, value) VALUES('outbox_dropped', ?)", (raw,))
    store._cx.commit()
    store._cx.close()

    again = Store(path)

    assert again.outbox_dropped() == 0
    _push_many(again, 5, max_rows=2)                 # vẫn dùng được, đếm lại từ 0
    assert again.outbox_dropped() == 3
    assert _dropped_kv_raw(again) == "3"


def test_valid_persisted_dropped_value_is_read_at_open(tmp_path):
    path = tmp_path / "t.db"
    store = Store(path)
    store.kv_set("outbox_dropped", 41)
    store._cx.close()

    assert Store(path).outbox_dropped() == 41


# ----------------------------------------------------------------------
# hạ trần trên backlog lớn: hội tụ qua nhiều push, mỗi push <= OUTBOX_DROP_CHUNK
# ----------------------------------------------------------------------

def test_lowering_cap_on_big_backlog_converges_in_chunks_and_never_goes_negative(tmp_path):
    path = tmp_path / "t.db"
    backlog = 2 * OUTBOX_DROP_CHUNK + 1000
    _seed_rows(path, backlog)
    store = Store(path)                              # _outbox_count khởi tạo bằng COUNT(*)
    assert store.outbox_count() == backlog
    cap = 100

    last_dropped = 0
    drops_per_push = []
    newest_ids = []
    for i in range(6):
        t0 = time.monotonic()
        rid = store.outbox_push("S0", "boot", 10_000 + i, {"i": i}, max_rows=cap)
        assert time.monotonic() - t0 < 2.0
        newest_ids.append(rid)
        drops_per_push.append(store.outbox_dropped() - last_dropped)
        last_dropped = store.outbox_dropped()
        assert store.outbox_count() >= 1
        assert store.outbox_count() == _db_count(store)       # RAM khớp bảng thật sau MỖI push
        assert rid in _db_ids(store)                           # dòng mới không bao giờ bị bỏ

    assert all(0 <= d <= OUTBOX_DROP_CHUNK for d in drops_per_push)
    # 11000 dòng, trần 100: 2 push đầu bỏ đúng 1 chunk, push 3 bỏ phần còn lại
    # (1002 + 1 - 100), các push sau chỉ bỏ 1 dòng (dòng mới vào).
    assert drops_per_push == [OUTBOX_DROP_CHUNK, OUTBOX_DROP_CHUNK,
                              backlog - 2 * OUTBOX_DROP_CHUNK + 2 + 1 - cap, 1, 1, 1]
    assert store.outbox_count() == cap == _db_count(store)    # đã hội tụ về trần
    # tổng đã bỏ + còn lại = tổng đã có (backlog + 6 push mới)
    assert store.outbox_dropped() + store.outbox_count() == backlog + 6
    assert _dropped_kv_raw(store) == str(store.outbox_dropped())
    assert _db_ids(store)[-6:] == newest_ids                  # sống sót = dòng MỚI nhất


def test_lowering_cap_first_push_drops_exactly_one_chunk(tmp_path):
    path = tmp_path / "t.db"
    _seed_rows(path, OUTBOX_DROP_CHUNK + 3000)
    store = Store(path)

    store.outbox_push("S0", "boot", 1, {}, max_rows=10)

    assert store.outbox_dropped() == OUTBOX_DROP_CHUNK
    assert store.outbox_count() == 3000 + 1 == _db_count(store)


# ----------------------------------------------------------------------
# outbox_delete + bộ đếm RAM
# ----------------------------------------------------------------------

def test_delete_of_already_dropped_id_does_not_decrement_counter(tmp_path):
    store = Store(tmp_path / "t.db")
    ids = _push_many(store, 3, max_rows=2)           # id đầu bị bỏ
    assert _db_ids(store) == ids[1:]
    assert store.outbox_count() == 2

    store.outbox_delete(ids[0])                       # id đã bị trần bỏ

    assert store.outbox_count() == 2 == _db_count(store)


def test_delete_of_unknown_id_does_not_decrement_counter(tmp_path):
    store = Store(tmp_path / "t.db")
    _push_many(store, 3)

    store.outbox_delete(999_999)

    assert store.outbox_count() == 3 == _db_count(store)


def test_delete_of_live_id_decrements_counter_once(tmp_path):
    store = Store(tmp_path / "t.db")
    ids = _push_many(store, 3, max_rows=2)

    store.outbox_delete(ids[2])
    assert store.outbox_count() == 1 == _db_count(store)
    store.outbox_delete(ids[2])                       # lần 2: không còn -> không trừ nữa
    assert store.outbox_count() == 1 == _db_count(store)
    store.outbox_delete(ids[1])
    assert store.outbox_count() == 0 == _db_count(store)


def test_random_mixed_sequence_keeps_counter_ids_and_dropped_exact(tmp_path):
    rng = random.Random(20260112)
    store = Store(tmp_path / "t.db")
    model = []                                        # id sống theo mô hình độc lập
    model_dropped = 0
    seen_ids = []
    for step in range(300):
        op = rng.random()
        if op < 0.65 or not seen_ids:
            cap = rng.choice([0, 0, 1, 3, 10, 25])
            serial = rng.choice(["A", "B", "C"])
            rid = store.outbox_push(serial, "boot", step, {"s": step}, max_rows=cap)
            model.append(rid)
            seen_ids.append(rid)
            if cap > 0:
                while len(model) > cap:
                    model.pop(0)
                    model_dropped += 1
        else:
            rid = rng.choice(seen_ids + [10_000_000])   # có thể là id sống / đã bỏ / đã xoá / lạ
            store.outbox_delete(rid)
            if rid in model:
                model.remove(rid)
        assert store.outbox_count() == _db_count(store) == len(model), "step %d" % step
        assert store.outbox_dropped() == model_dropped, "step %d" % step
    assert _db_ids(store) == model
    assert model_dropped > 0                          # chuỗi seed có thực sự kích hoạt trần
    assert _dropped_kv_raw(store) == str(model_dropped)


# ----------------------------------------------------------------------
# rollback: lỗi trong transaction không để lại dấu vết
# ----------------------------------------------------------------------

class _FailingCx:
    """Proxy quanh sqlite3.Connection (kiểu C, không patch được từng method):
    ném lỗi ở câu SQL chứa `fail_on` (hoặc ở commit khi fail_on == 'COMMIT')."""

    def __init__(self, real, fail_on):
        self._real = real
        self._fail_on = fail_on

    def execute(self, sql, *args):
        if self._fail_on != "COMMIT" and self._fail_on in sql:
            raise sqlite3.OperationalError("injected failure")
        return self._real.execute(sql, *args)

    def commit(self):
        if self._fail_on == "COMMIT":
            raise sqlite3.OperationalError("injected commit failure")
        return self._real.commit()

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.mark.parametrize("fail_on", [
    "DELETE FROM outbox WHERE id IN",     # sau INSERT, trước khi bỏ dòng cũ
    "INSERT INTO kv",                     # sau INSERT + DELETE, trước khi ghi bộ đếm bền
    "COMMIT",                             # mọi câu SQL xong, commit hỏng
])
def test_exception_inside_push_transaction_rolls_back_table_and_ram_counters(tmp_path, fail_on):
    store = Store(tmp_path / "t.db")
    _push_many(store, 5, max_rows=3)                  # còn 3 dòng, đã bỏ 2
    before_ids, before_dropped = _db_ids(store), store.outbox_dropped()
    assert (store.outbox_count(), before_dropped) == (3, 2)
    real = store._cx
    store._cx = _FailingCx(real, fail_on)

    with pytest.raises(sqlite3.OperationalError):
        store.outbox_push("S1", "boot", 99, {"x": 1}, max_rows=3)
    store._cx = real

    assert _db_ids(store) == before_ids               # SELECT cùng kết nối: INSERT dở phải bị rollback
    assert store.outbox_count() == 3
    assert store.outbox_dropped() == before_dropped
    assert _dropped_kv_raw(store) == "2"
    # không có gì "mắc kẹt": push kế tiếp chạy bình thường và đếm đúng
    rid = store.outbox_push("S1", "boot", 100, {"x": 2}, max_rows=3)
    assert _db_ids(store) == before_ids[1:] + [rid]
    assert store.outbox_count() == 3 == _db_count(store)
    assert store.outbox_dropped() == 3


def test_unserialisable_payload_raises_and_leaves_state_and_lock_clean(tmp_path):
    store = Store(tmp_path / "t.db")
    ids = _push_many(store, 3, max_rows=3)

    with pytest.raises(TypeError):
        store.outbox_push("S1", "boot", 50, {"bad": object()}, max_rows=3)

    assert _db_ids(store) == ids
    assert store.outbox_count() == 3 and store.outbox_dropped() == 0
    assert store._lock.acquire(timeout=1), "lock bị giữ sau khi push ném lỗi"
    store._lock.release()
    assert store.outbox_push("S1", "boot", 51, {"ok": 1}, max_rows=3) == ids[-1] + 1


# ----------------------------------------------------------------------
# không deadlock
# ----------------------------------------------------------------------

def test_push_with_cap_from_thread_does_not_deadlock_with_concurrent_readers(tmp_path):
    store = Store(tmp_path / "t.db")
    n_push, cap = 150, 20
    errors = []
    done = threading.Event()

    def pusher():
        try:
            for i in range(n_push):
                store.outbox_push("AB"[i % 2], "boot", i, {"i": i}, max_rows=cap)
        except Exception as exc:                     # noqa: BLE001
            errors.append(exc)
        finally:
            done.set()

    def reader():
        try:
            while not done.is_set():
                store.outbox_oldest("A")
                store.outbox_oldest_age_s()
                assert store.outbox_count() >= 0
                assert store.outbox_dropped() >= 0
                store.kv_get("outbox_dropped")
        except Exception as exc:                     # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=pusher, daemon=True),
               threading.Thread(target=reader, daemon=True),
               threading.Thread(target=reader, daemon=True)]
    for t in threads:
        t.start()
    deadline = time.monotonic() + 10                 # một hạn chung cho cả 3 thread
    for t in threads:
        t.join(timeout=max(deadline - time.monotonic(), 0.1))

    assert not any(t.is_alive() for t in threads), "deadlock: push/readers không kết thúc"
    assert errors == []
    assert store.outbox_count() == cap == _db_count(store)
    assert store.outbox_dropped() + store.outbox_count() == n_push


# ----------------------------------------------------------------------
# outbox_oldest_age_s
# ----------------------------------------------------------------------

def test_oldest_age_is_none_when_empty(tmp_path):
    store = Store(tmp_path / "t.db")

    assert store.outbox_oldest_age_s() is None
    store.outbox_delete(store.outbox_push("S1", "b", 1, {}))
    assert store.outbox_oldest_age_s() is None


def test_oldest_age_is_small_float_for_fresh_row(tmp_path):
    store = Store(tmp_path / "t.db")
    store.outbox_push("S1", "b", 1, {})

    age = store.outbox_oldest_age_s()

    assert isinstance(age, float) and 0.0 <= age < 5.0


def test_oldest_age_uses_globally_oldest_row_and_clamps_clock_going_backwards(tmp_path, monkeypatch):
    clock = {"t": 1000.0}
    monkeypatch.setattr(store_mod, "time", types.SimpleNamespace(time=lambda: clock["t"]))
    store = Store(tmp_path / "t.db")
    first = store.outbox_push("A", "b", 1, {})
    clock["t"] = 1004.0
    store.outbox_push("B", "b", 2, {})
    clock["t"] = 1010.5

    assert store.outbox_oldest_age_s() == pytest.approx(10.5)
    store.outbox_delete(first)                                    # cũ nhất đổi sang dòng B
    assert store.outbox_oldest_age_s() == pytest.approx(6.5)
    clock["t"] = 900.0                                            # đồng hồ lùi (NTP)
    assert store.outbox_oldest_age_s() == 0.0


# ----------------------------------------------------------------------
# EdgeAgent._flush_loop truyền settings.outbox_max_rows
# ----------------------------------------------------------------------

class _FakeFlushAgent:
    """Object tối thiểu cho EdgeAgent._flush_loop (cùng kiểu _FakeAgent trong
    test_scheduler*.py: gán thẳng method của EdgeAgent, không chạy __init__)."""
    _flush_loop = EdgeAgent._flush_loop

    def __init__(self, store):
        self.store = store
        self._pending = {}
        self._boot_id = "boot-1"
        self._stopping = asyncio.Event()


async def _run_rounds(agent, rounds):
    """Chạy _flush_loop; mỗi vòng nạp `_pending` rồi đợi nó được rút hết (push
    là đồng bộ ngay sau khi hoán đổi _pending nên rỗng = đã push xong)."""
    task = asyncio.create_task(agent._flush_loop())
    try:
        for pending in rounds:
            agent._pending = pending
            for _ in range(400):
                if not agent._pending:
                    break
                await asyncio.sleep(0.005)
            assert not agent._pending, "_flush_loop không rút _pending"
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.anyio
async def test_flush_loop_applies_outbox_max_rows_from_settings(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "submit_interval_s", 0.01)
    monkeypatch.setattr(settings, "outbox_max_rows", 3)
    store = Store(tmp_path / "t.db")
    agent = _FakeFlushAgent(store)
    rounds = [{"S1": [{"ch": "w", "v": r}], "S2": [{"ch": "w", "v": r}]} for r in range(5)]

    await _run_rounds(agent, rounds)

    assert store.outbox_count() == 3 == _db_count(store)
    assert store.outbox_dropped() == 10 - 3
    survivors = store._cx.execute("SELECT serial, seq FROM outbox ORDER BY id").fetchall()
    assert survivors == [("S2", 4), ("S1", 5), ("S2", 5)]         # 3 dòng mới nhất của 10


@pytest.mark.anyio
async def test_flush_loop_default_cap_zero_keeps_every_row(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "submit_interval_s", 0.01)
    assert settings.outbox_max_rows == 0
    store = Store(tmp_path / "t.db")
    agent = _FakeFlushAgent(store)

    await _run_rounds(agent, [{"S1": [{"ch": "w", "v": r}]} for r in range(8)])

    assert store.outbox_count() == 8 == _db_count(store)
    assert store.outbox_dropped() == 0


@pytest.mark.anyio
async def test_flush_loop_picks_up_cap_change_without_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "submit_interval_s", 0.01)
    store = Store(tmp_path / "t.db")
    agent = _FakeFlushAgent(store)
    task = asyncio.create_task(agent._flush_loop())
    try:
        for r in range(4):                                         # cap 0: giữ hết
            agent._pending = {"S1": [{"v": r}]}
            while agent._pending:
                await asyncio.sleep(0.005)
        assert store.outbox_count() == 4 and store.outbox_dropped() == 0
        settings.outbox_max_rows = 2                               # hot-reload đặt cap
        agent._pending = {"S1": [{"v": 99}]}
        while agent._pending:
            await asyncio.sleep(0.005)
        assert store.outbox_count() == 2 and store.outbox_dropped() == 3   # 4 + 1 - cap 2 = bỏ 3
        agent._pending = {"S1": [{"v": 100}]}
        while agent._pending:
            await asyncio.sleep(0.005)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert store.outbox_count() == 2 == _db_count(store)
    assert store.outbox_dropped() == 4


# ----------------------------------------------------------------------
# giá trị âm ở import time -> 0 (reload() có test riêng ở test_config.py)
# ----------------------------------------------------------------------

def test_negative_env_at_import_time_is_clamped_to_zero(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith("EDGE_")}
    env["EDGE_OUTBOX_MAX_ROWS"] = "-7"
    env["EDGE_STATE_DIR"] = str(tmp_path)
    env["PYTHONPATH"] = str(REPO_ROOT)

    out = subprocess.run(
        [sys.executable, "-c",
         "from edge_collector.config import settings; print(settings.outbox_max_rows)"],
        cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=60)

    assert out.returncode == 0, out.stderr
    assert out.stdout.strip().splitlines()[-1] == "0"
