# -*- coding: utf-8 -*-
"""Test Store (edge_collector/store.py) - cover history_recent()
(nguồn dữ liệu panel 'Live activity' ở /setup, xem settings_api.py và review
2026-09-17) và smt_outbox/smt_quarantine/smt_next_seq (task smt-uplink-p1).
Các method khác (outbox/history_latest/history_stats) chưa có test riêng."""
import pytest

from edge_collector.store import Store


def test_store_history_recent_orders_desc_and_respects_limit(tmp_path):
    store = Store(tmp_path / "test.db")
    store.history_insert_many([
        ("EDGE-A", "temp", 100.0, 20.0, None, 0, 1),
        ("EDGE-A", "temp", 200.0, 21.0, None, 0, 1),
        ("EDGE-B", "hum", 150.0, 55.0, None, 0, 1),
        ("EDGE-B", "hum", 300.0, 56.0, None, 0, 1),
    ])

    rows = store.history_recent(limit=2)

    assert len(rows) == 2
    assert [r["ts"] for r in rows] == [300.0, 200.0]
    assert rows[0]["serial"] == "EDGE-B" and rows[0]["ch"] == "hum"
    assert rows[1]["serial"] == "EDGE-A" and rows[1]["ch"] == "temp"


def test_store_history_recent_returns_all_when_limit_exceeds_row_count(tmp_path):
    store = Store(tmp_path / "test.db")
    store.history_insert_many([
        ("EDGE-A", "temp", 100.0, 20.0, None, 0, 1),
        ("EDGE-A", "temp", 200.0, 21.0, None, 0, 1),
    ])

    rows = store.history_recent(limit=50)

    assert len(rows) == 2
    assert [r["ts"] for r in rows] == [200.0, 100.0]


# ----------------------------------------------------------------------
# smt_outbox / smt_quarantine (task smt-uplink-p1)
# ----------------------------------------------------------------------

def _payload(n_bytes, tag="e"):
    # JSON hợp lệ có đúng n_bytes byte (ASCII)
    head = '{"t":"%s","x":"' % tag
    return head + "x" * (n_bytes - len(head) - 2) + '"}'


def test_smt_outbox_batch_oldest_first_and_respects_max_events(tmp_path):
    store = Store(tmp_path / "t.db")
    for i in range(5):
        store.smt_outbox_push("ev%d" % i, "counter", _payload(50, i))

    batch = store.smt_outbox_batch(max_events=3, max_bytes=10_000)

    assert [b["event_id"] for b in batch] == ["ev0", "ev1", "ev2"]
    assert all(b["bytes"] == 50 for b in batch)
    assert batch[0]["payload"] == _payload(50, 0)


def test_smt_outbox_batch_stops_before_exceeding_max_bytes(tmp_path):
    store = Store(tmp_path / "t.db")
    for i in range(4):
        store.smt_outbox_push("ev%d" % i, "counter", _payload(100, i))

    assert [b["event_id"] for b in store.smt_outbox_batch(10, 300)] == ["ev0", "ev1", "ev2"]
    assert [b["event_id"] for b in store.smt_outbox_batch(10, 299)] == ["ev0", "ev1"]


def test_smt_outbox_batch_always_returns_one_oversize_event(tmp_path):
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("big", "board.completed", _payload(5000))
    store.smt_outbox_push("small", "counter", _payload(10))

    assert [b["event_id"] for b in store.smt_outbox_batch(10, 1000)] == ["big"]


def test_smt_outbox_bytes_counts_utf8_not_characters(tmp_path):
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("ev", "counter", '{"s":"ââ"}')   # 2 ký tự -> 4 byte UTF-8

    expected = len('{"s":""}') + 4
    assert store.smt_outbox_stats()["bytes"] == expected
    # cột bytes (dùng cho giới hạn 1 MB/batch và để seed lại bộ đếm khi mở lại)
    assert store.smt_outbox_batch(10, 10_000)[0]["bytes"] == expected
    assert _smt_table_totals(store) == (1, expected)


def test_smt_outbox_event_id_unique(tmp_path):
    import sqlite3
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("dup", "counter", "{}")

    with pytest.raises(sqlite3.IntegrityError):
        store.smt_outbox_push("dup", "counter", "{}")
    assert store.smt_outbox_stats()["pending"] == 1


def test_smt_outbox_delete_and_stats(tmp_path):
    store = Store(tmp_path / "t.db")
    assert store.smt_outbox_stats() == {"pending": 0, "bytes": 0, "oldest_age_s": 0.0}
    for i in range(3):
        store.smt_outbox_push("ev%d" % i, "counter", _payload(40, i))

    store.smt_outbox_delete(["ev0", "ev2", "not-there"])
    store.smt_outbox_delete([])

    st = store.smt_outbox_stats()
    assert st["pending"] == 1 and st["bytes"] == 40
    assert 0.0 <= st["oldest_age_s"] < 5.0
    assert [b["event_id"] for b in store.smt_outbox_batch(10, 10_000)] == ["ev1"]


def test_smt_quarantine_move_is_atomic_and_idempotent(tmp_path):
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("poison", "alarm.raised", '{"p":1}')
    store.smt_outbox_push("ok", "alarm.raised", '{"p":2}')

    assert store.smt_quarantine_move("poison", "http 413: too large") is True
    assert store.smt_quarantine_move("poison", "again") is False
    assert store.smt_quarantine_move("never-existed", "x") is False

    assert store.smt_quarantine_count() == 1
    assert [b["event_id"] for b in store.smt_outbox_batch(10, 10_000)] == ["ok"]
    row = store._cx.execute("SELECT event_id, payload, reason FROM smt_quarantine").fetchone()
    assert row == ("poison", '{"p":1}', "http 413: too large")


def _smt_table_totals(store):
    return store._cx.execute(
        "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM smt_outbox").fetchone()


def _smt_counter_totals(store):
    st = store.smt_outbox_stats()
    return (st["pending"], st["bytes"])


def test_smt_outbox_ram_counters_match_table_through_every_mutation_regression_r2(tmp_path):
    """Regression (review vòng 2): count/bytes giữ trong RAM thay cho COUNT/SUM
    mỗi lần hỏi - phải khớp bảng sau push / delete (cả id không tồn tại, id
    trùng trong cùng lệnh) / quarantine_move (cả khi event đã đi)."""
    store = Store(tmp_path / "t.db")
    for i, size in enumerate((40, 70, 110, 55)):
        store.smt_outbox_push("ev%d" % i, "counter", _payload(size, i))
    assert _smt_counter_totals(store) == _smt_table_totals(store) == (4, 275)

    store.smt_outbox_delete(["ev1", "missing", "ev1"])
    assert _smt_counter_totals(store) == _smt_table_totals(store) == (3, 205)

    store.smt_outbox_delete(["missing-only"])
    assert _smt_counter_totals(store) == _smt_table_totals(store) == (3, 205)

    assert store.smt_quarantine_move("ev2", "http 413") is True
    assert store.smt_quarantine_move("ev2", "again") is False
    assert _smt_counter_totals(store) == _smt_table_totals(store) == (2, 95)

    store.smt_outbox_delete(["ev0", "ev3"])
    assert _smt_counter_totals(store) == _smt_table_totals(store) == (0, 0)
    assert store.smt_outbox_stats()["oldest_age_s"] == 0.0


def test_smt_outbox_failed_duplicate_push_does_not_bump_counters(tmp_path):
    import sqlite3
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("dup", "counter", _payload(30))

    with pytest.raises(sqlite3.IntegrityError):
        store.smt_outbox_push("dup", "counter", _payload(30))

    assert _smt_counter_totals(store) == _smt_table_totals(store) == (1, 30)


def test_smt_outbox_reopened_store_seeds_counters_from_table_regression_r2(tmp_path):
    path = tmp_path / "t.db"
    first = Store(path)
    for i, size in enumerate((40, 70, 110)):
        first.smt_outbox_push("ev%d" % i, "counter", _payload(size, i))
    first.smt_outbox_delete(["ev1"])
    first._cx.close()

    reopened = Store(path)

    assert _smt_counter_totals(reopened) == _smt_table_totals(reopened) == (2, 150)
    reopened.smt_outbox_push("ev9", "counter", _payload(20))
    assert _smt_counter_totals(reopened) == _smt_table_totals(reopened) == (3, 170)


def test_smt_outbox_oldest_age_from_oldest_row(tmp_path):
    store = Store(tmp_path / "t.db")
    store.smt_outbox_push("old", "counter", "{}")
    store.smt_outbox_push("new", "counter", "{}")
    store._cx.execute("UPDATE smt_outbox SET created_at = created_at - 100 WHERE event_id='old'")
    store._cx.commit()

    assert 99.0 <= store.smt_outbox_stats()["oldest_age_s"] <= 105.0
    store.smt_outbox_delete(["old"])
    assert store.smt_outbox_stats()["oldest_age_s"] < 5.0


def test_smt_next_seq_independent_from_serial_counters(tmp_path):
    store = Store(tmp_path / "t.db")
    store.next_seq("SER1")
    store.next_seq("SER1")

    assert [store.smt_next_seq() for _ in range(3)] == [1, 2, 3]
    assert store.next_seq("SER1") == 3


def test_kv_dict_keeps_numeric_looking_config_rev_as_string(tmp_path):
    """Fix-History 2026-10-02: kv_set chuỗi thô "1e5" rồi kv_get sẽ json.loads
    thành 100000.0 - smt_uplink lưu cả dict nên config_rev giữ đúng chuỗi."""
    store = Store(tmp_path / "t.db")
    store.kv_set("smt_config", {"config_rev": "1e5", "lines": []})

    assert store.kv_get("smt_config") == {"config_rev": "1e5", "lines": []}
    store.kv_set("raw", "1e5")
    assert store.kv_get("raw") == 100000.0       # cạm bẫy mà dict tránh được
