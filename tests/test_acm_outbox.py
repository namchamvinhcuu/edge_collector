# -*- coding: utf-8 -*-
"""Store-level tests for the durable acm outbox (plan acm-edge-upgrade, step 11): the table
`acm_outbox`, the per-node seq reservation (`acm_seq_reserve`), the READINGS cap of
`acm_outbox_push`, `acm_outbox_oldest`, `acm_outbox_delete` and `acm_outbox_stats`.

The in-RAM counters of the Store (batches / rows / bytes / dropped) are an optimisation over
SELECT COUNT/SUM: every test that changes the table also compares them with a FRESH SELECT done
through an independent sqlite connection (`fresh()`), which is the oracle. Nothing here touches the
network, the real .env or var*/ - every Store lives in tmp_path."""
import json
import random
import sqlite3
import time

import pytest

from edge_collector.acm_rows import SEQ_MAX, seq_at
from edge_collector.store import OUTBOX_DROP_CHUNK, Store

DROPPED_KEY = "acm_outbox_dropped"


def batch(n, tag=0):
    """One outbox batch (payload_json, n_rows, bytes) holding `n` tiny rows."""
    payload = json.dumps([{"t": tag, "i": i} for i in range(n)], separators=(",", ":"))
    return (payload, n, len(payload))


def db(path):
    return sqlite3.connect(str(path))


def fresh(path):
    """(batches, rows, bytes) from a brand-new SELECT through an independent connection."""
    cx = db(path)
    try:
        return cx.execute("SELECT COUNT(*), COALESCE(SUM(n_rows), 0), COALESCE(SUM(bytes), 0) "
                          "FROM acm_outbox").fetchone()
    finally:
        cx.close()


def ids_of(path):
    cx = db(path)
    try:
        return [r[0] for r in cx.execute("SELECT id FROM acm_outbox ORDER BY id")]
    finally:
        cx.close()


def stored_dropped(path):
    cx = db(path)
    try:
        row = cx.execute("SELECT value FROM kv WHERE key=?", (DROPPED_KEY,)).fetchone()
    finally:
        cx.close()
    return int(row[0]) if row else 0


def stored_seq(path, node):
    cx = db(path)
    try:
        row = cx.execute("SELECT seq FROM seq_counter WHERE serial=?", ("acm:" + node,)).fetchone()
    finally:
        cx.close()
    return row[0] if row else None


def set_seq(path, node, value):
    cx = db(path)
    cx.execute("INSERT INTO seq_counter(serial, seq) VALUES(?,?) "
               "ON CONFLICT(serial) DO UPDATE SET seq=excluded.seq", ("acm:" + node, value))
    cx.commit()
    cx.close()


def raw_insert(path, payload, n_rows, size, created_at=None):
    """A row put in by someone else (hand edit / disk fault): bypasses the Store."""
    cx = db(path)
    cx.execute("INSERT INTO acm_outbox(payload, n_rows, bytes, created_at) VALUES(?,?,?,?)",
               (payload, n_rows, size, time.time() if created_at is None else created_at))
    cx.commit()
    cx.close()


def check(store, path):
    """In-RAM counters + persisted dropped == the database, after ANY operation."""
    stats = store.acm_outbox_stats()
    assert (stats["batches"], stats["rows"], stats["bytes"]) == tuple(fresh(path)), stats
    assert stats["dropped"] == stored_dropped(path), stats
    return stats


@pytest.fixture
def path(tmp_path):
    return tmp_path / "ob.db"


@pytest.fixture
def store(path):
    return Store(path)


# ======================================================================
# 6. cap + counters
# ======================================================================
def test_empty_outbox_stats(store, path):
    stats = check(store, path)

    assert stats["batches"] == stats["rows"] == stats["bytes"] == stats["dropped"] == 0
    assert stats["oldest_age_s"] is None
    assert set(stats) == {"batches", "rows", "bytes", "dropped", "oldest_age_s"}
    assert store.acm_outbox_oldest(10 ** 9, 10 ** 9) == []


def test_push_without_batches_is_a_noop(store, path):
    assert store.acm_outbox_push([], max_rows=5) == 0
    check(store, path)


def test_push_counts_batches_rows_and_bytes(store, path):
    b1, b2 = batch(3), batch(7)

    dropped = store.acm_outbox_push([b1, b2])

    assert dropped == 0
    stats = check(store, path)
    assert (stats["batches"], stats["rows"], stats["bytes"]) == (2, 10, b1[2] + b2[2])
    assert isinstance(stats["oldest_age_s"], float) and 0 <= stats["oldest_age_s"] < 60


def test_cap_counts_readings_not_batches(store, path):
    """Three 4-row batches against a cap of 10 READINGS: 12 > 10 -> the oldest batch goes. A cap
    that counted batches (3 <= 10) would drop nothing."""
    for tag in range(3):
        store.acm_outbox_push([batch(4, tag)], max_rows=10)
        check(store, path)

    stats = check(store, path)
    assert (stats["batches"], stats["rows"], stats["dropped"]) == (2, 8, 4)
    kept = [b["rows"][0]["t"] for b in store.acm_outbox_oldest(100, 10 ** 9)]
    assert kept == [1, 2]                                     # the OLDEST (tag 0) was dropped


def test_cap_drops_oldest_whole_batches_and_stops_once_under_the_cap(store, path):
    store.acm_outbox_push([batch(10, 0), batch(10, 1), batch(5, 2)])     # no cap yet: 25 rows
    before = ids_of(path)

    dropped = store.acm_outbox_push([batch(3, 3)], max_rows=10)

    # excess = 25 + 3 - 10 = 18: batch 0 (10) < 18 -> continue, batch 1 (10) -> 20 >= 18 -> stop
    assert dropped == 20
    stats = check(store, path)
    assert (stats["rows"], stats["batches"], stats["dropped"]) == (8, 2, 20)
    assert ids_of(path)[0] == before[2]                      # batch 2 (5 rows) survived, whole
    assert ids_of(path)[1] > before[2]


def test_cap_never_drops_the_batch_just_inserted(store, path):
    store.acm_outbox_push([batch(5, 0)], max_rows=10)

    dropped = store.acm_outbox_push([batch(50, 1)], max_rows=10)      # alone it is already > cap

    assert dropped == 5
    stats = check(store, path)
    assert (stats["batches"], stats["rows"]) == (1, 50)               # kept in full, over the cap


def test_cap_keeps_every_batch_of_one_push_even_when_together_over_the_cap(store, path):
    dropped = store.acm_outbox_push([batch(10, 0), batch(10, 1), batch(5, 2)], max_rows=10)

    assert dropped == 0
    stats = check(store, path)
    assert (stats["batches"], stats["rows"]) == (3, 25)


@pytest.mark.parametrize("cap", [0, -1, -100])
def test_cap_zero_or_negative_means_unlimited(store, path, cap):
    for tag in range(20):
        assert store.acm_outbox_push([batch(50, tag)], max_rows=cap) == 0

    stats = check(store, path)
    assert (stats["batches"], stats["rows"], stats["dropped"]) == (20, 1000, 0)


def test_push_default_max_rows_is_unlimited(store, path):
    for tag in range(5):
        store.acm_outbox_push([batch(50, tag)])

    assert check(store, path)["rows"] == 250


def test_dropped_counter_is_persisted_and_survives_reopen_and_keeps_accumulating(path):
    store = Store(path)
    for tag in range(3):
        store.acm_outbox_push([batch(4, tag)], max_rows=10)
    assert check(store, path)["dropped"] == 4

    reopened = Store(path)
    stats = check(reopened, path)

    assert (stats["batches"], stats["rows"], stats["dropped"]) == (2, 8, 4)
    reopened.acm_outbox_push([batch(4, 3)], max_rows=10)             # 8 + 4 - 10 = 2 -> drop one
    assert check(reopened, path)["dropped"] == 8
    assert check(Store(path), path)["dropped"] == 8


@pytest.mark.parametrize("raw", ["abc", "-5", "1e400", "null", ""])
def test_a_damaged_dropped_kv_reads_as_zero_not_a_crash(path, raw):
    Store(path)                                                       # create the schema
    cx = db(path)
    cx.execute("INSERT INTO kv(key, value) VALUES(?,?)", (DROPPED_KEY, raw))
    cx.commit()
    cx.close()

    store = Store(path)

    assert store.acm_outbox_stats()["dropped"] == 0


def test_chunk_limit_of_a_push_converges_over_pushes(store, path):
    """OUTBOX_DROP_CHUNK bounds how many batches one push drops (a huge excess must not freeze the
    loop); the next pushes finish the job."""
    n = OUTBOX_DROP_CHUNK + 100
    store.acm_outbox_push([batch(1, i) for i in range(n)])

    dropped = store.acm_outbox_push([batch(1, -1)], max_rows=1)

    assert dropped == OUTBOX_DROP_CHUNK
    stats = check(store, path)
    assert stats["rows"] == n + 1 - OUTBOX_DROP_CHUNK
    # 101 rows left (100 old + the -1 batch); the next push needs 101 more drops: all of them
    dropped2 = store.acm_outbox_push([batch(1, -2)], max_rows=1)
    assert dropped2 == 101
    stats = check(store, path)
    assert stats["rows"] == 1 and stats["batches"] == 1      # only the batch just inserted


def test_push_is_atomic_one_bad_batch_rolls_back_the_whole_push(store, path):
    store.acm_outbox_push([batch(2, 0)])
    good = batch(3, 1)
    bad = (None, 3, 10)                                              # payload NOT NULL

    with pytest.raises(sqlite3.IntegrityError):
        store.acm_outbox_push([good, bad], max_rows=1)

    stats = check(store, path)                                       # nothing half-written
    assert (stats["batches"], stats["rows"], stats["dropped"]) == (1, 2, 0)
    store.acm_outbox_push([good])                                    # the store still works
    assert check(store, path)["rows"] == 5


def test_counters_equal_a_fresh_select_after_every_operation_seeded_fuzz(path):
    rng = random.Random(20261214)
    store = Store(path)
    last_dropped = 0
    for step in range(400):
        op = rng.choice(("push", "push", "push", "delete", "oldest", "corrupt", "reopen"))
        if op == "push":
            cap = rng.choice((0, 0, 5, 20, 60))
            max_id = max(ids_of(path), default=0)
            batches = [batch(rng.randint(1, 15), step) for _ in range(rng.randint(1, 4))]
            dropped = store.acm_outbox_push(batches, max_rows=cap)
            stats = check(store, path)
            assert dropped >= 0
            if cap > 0:
                # either under the cap, or only batches of THIS push remain
                assert stats["rows"] <= cap or all(i > max_id for i in ids_of(path)), step
            assert all(i > max_id for i in ids_of(path)[-len(batches):]), step   # new ones kept
        elif op == "delete":
            existing = ids_of(path)
            pick = rng.sample(existing, min(len(existing), rng.randint(0, 3)))
            ghost = [rng.randint(1, 10_000) for _ in range(rng.randint(0, 3))]   # maybe dropped
            store.acm_outbox_delete(pick + ghost + pick[:1])                     # duplicate id too
            check(store, path)
        elif op == "oldest":
            got = store.acm_outbox_oldest(rng.randint(1, 40), rng.randint(1, 3000))
            assert [g["id"] for g in got] == sorted(g["id"] for g in got)
            check(store, path)
        elif op == "corrupt":
            raw_insert(path, rng.choice(("{bad", '{"a":1}', "[1", "")), rng.randint(1, 9), 5)
            store = Store(path)                                       # counters rebuilt on open
            check(store, path)
        else:
            store = Store(path)
            check(store, path)
        now = store.acm_outbox_stats()["dropped"]
        assert now >= last_dropped                                    # never goes backwards
        last_dropped = now


# ======================================================================
# delete
# ======================================================================
def test_delete_subtracts_only_what_is_really_deleted(store, path):
    store.acm_outbox_push([batch(3, 0), batch(4, 1), batch(5, 2)])
    ids = ids_of(path)

    store.acm_outbox_delete([ids[0], ids[0], 99_999])                 # duplicate + nonexistent

    stats = check(store, path)
    assert (stats["batches"], stats["rows"]) == (2, 9)


def test_delete_of_an_id_the_cap_already_dropped_does_not_subtract_twice(store, path):
    store.acm_outbox_push([batch(4, 0)], max_rows=5)
    first = ids_of(path)[0]
    store.acm_outbox_push([batch(4, 1)], max_rows=5)                  # 8 > 5 -> batch 0 dropped
    assert first not in ids_of(path)
    before = check(store, path)

    store.acm_outbox_delete([first])

    after = check(store, path)
    keys = ("batches", "rows", "bytes", "dropped")
    assert [after[k] for k in keys] == [before[k] for k in keys]
    assert before["rows"] == 4 and before["dropped"] == 4


def test_delete_accepts_an_iterator_and_ignores_an_empty_one(store, path):
    store.acm_outbox_push([batch(2, 0), batch(2, 1)])
    ids = ids_of(path)

    store.acm_outbox_delete(iter([]))
    assert check(store, path)["batches"] == 2
    store.acm_outbox_delete(i for i in ids[:1])

    assert check(store, path)["batches"] == 1


# ======================================================================
# oldest
# ======================================================================
def test_oldest_returns_decoded_batches_oldest_first_without_deleting(store, path):
    b = [batch(2, 0), batch(3, 1)]
    store.acm_outbox_push(b)

    got = store.acm_outbox_oldest(100, 10 ** 9)

    assert [g["n_rows"] for g in got] == [2, 3]
    assert [g["bytes"] for g in got] == [b[0][2], b[1][2]]
    assert got[0]["rows"] == json.loads(b[0][0]) and got[1]["rows"] == json.loads(b[1][0])
    assert set(got[0]) == {"id", "n_rows", "bytes", "rows"}
    assert got[0]["id"] < got[1]["id"]
    assert check(store, path)["batches"] == 2                          # a read, not a pop


def test_oldest_honours_the_row_limit(store):
    store.acm_outbox_push([batch(3, 0), batch(3, 1), batch(3, 2)])

    assert [g["n_rows"] for g in store.acm_outbox_oldest(6, 10 ** 9)] == [3, 3]      # 6 <= 6
    assert [g["n_rows"] for g in store.acm_outbox_oldest(5, 10 ** 9)] == [3]         # 6 > 5


def test_oldest_honours_the_byte_limit(store):
    b = [batch(3, 0), batch(3, 1), batch(3, 2)]
    store.acm_outbox_push(b)

    assert len(store.acm_outbox_oldest(10 ** 9, b[0][2] + b[1][2])) == 2
    assert len(store.acm_outbox_oldest(10 ** 9, b[0][2] + b[1][2] - 1)) == 1


@pytest.mark.parametrize("max_rows,max_bytes", [(1, 10 ** 9), (10 ** 9, 1), (0, 0), (-5, -5)])
def test_oldest_returns_at_least_one_batch_even_when_it_alone_exceeds_the_limits(
        store, max_rows, max_bytes):
    store.acm_outbox_push([batch(50, 0), batch(50, 1)])

    got = store.acm_outbox_oldest(max_rows, max_bytes)

    assert [g["n_rows"] for g in got] == [50]


def test_oldest_looks_at_no_more_than_64_batches(store):
    store.acm_outbox_push([batch(1, i) for i in range(100)])

    assert len(store.acm_outbox_oldest(10 ** 9, 10 ** 9)) == 64


@pytest.mark.parametrize("bad", ["{bad", '{"a":1}', "[1,", '"text"', "7", "null", ""])
def test_oldest_deletes_and_counts_a_corrupt_batch_instead_of_blocking(store, path, bad):
    store.acm_outbox_push([batch(2, 0)])
    raw_insert(path, bad, 7, 11)
    store.acm_outbox_push([batch(3, 1)])
    store = Store(path)                                               # rebuilt counters include it
    assert check(store, path)["rows"] == 12

    got = store.acm_outbox_oldest(10 ** 9, 10 ** 9)

    assert [g["n_rows"] for g in got] == [2, 3]                       # corrupt one skipped
    stats = check(store, path)
    assert (stats["batches"], stats["rows"], stats["dropped"]) == (2, 5, 7)
    assert stored_dropped(path) == 7                                  # persisted, survives reopen
    assert Store(path).acm_outbox_stats()["dropped"] == 7


def test_oldest_with_a_corrupt_head_and_nothing_else_returns_empty_and_unblocks(store, path):
    raw_insert(path, "{bad", 4, 4)
    store = Store(path)

    assert store.acm_outbox_oldest(10 ** 9, 10 ** 9) == []

    stats = check(store, path)
    assert (stats["batches"], stats["rows"], stats["dropped"]) == (0, 0, 4)
    assert store.acm_outbox_oldest(10 ** 9, 10 ** 9) == []             # nothing left to trip over


def test_oldest_age_follows_the_first_row(path):
    Store(path)
    raw_insert(path, "[]", 0, 2, created_at=time.time() - 100)
    raw_insert(path, "[]", 0, 2, created_at=time.time() - 1)

    age = Store(path).acm_outbox_stats()["oldest_age_s"]

    assert 100 <= age < 160


# ======================================================================
# 5. seq reservation
# ======================================================================
def test_seq_reserve_first_reservation_starts_at_zero_and_persists_the_last_used(store, path):
    out = store.acm_seq_reserve({"A": 3, "B": 2})

    assert out == {"A": 0, "B": 0}
    assert (stored_seq(path, "A"), stored_seq(path, "B")) == (3, 2)
    assert [seq_at(out["A"], i) for i in (1, 2, 3)] == [1, 2, 3]


def test_seq_reserve_continues_per_node_independently(store, path):
    store.acm_seq_reserve({"A": 3, "B": 2})

    out = store.acm_seq_reserve({"A": 2})

    assert out == {"A": 3}
    assert (stored_seq(path, "A"), stored_seq(path, "B")) == (5, 2)    # B untouched


def test_seq_reserve_skips_counts_below_one(store, path):
    out = store.acm_seq_reserve({"A": 0, "B": -3, "C": 1})

    assert out == {"C": 0}
    assert (stored_seq(path, "A"), stored_seq(path, "B"), stored_seq(path, "C")) == (None, None, 1)


def test_seq_reserve_is_one_transaction_a_failure_reserves_nothing(store, path):
    with pytest.raises(TypeError):
        store.acm_seq_reserve({"A": 2, "B": "x"})        # B blows up after A was already written

    assert stored_seq(path, "A") is None
    assert store.acm_seq_reserve({"A": 1}) == {"A": 0}   # the store still works


def test_seq_reservation_survives_reopen_so_a_crash_leaves_a_gap_never_a_reuse(path):
    first = Store(path)
    base = first.acm_seq_reserve({"A": 5})["A"]           # reserved, then "crash" before any push

    second = Store(path)
    base2 = second.acm_seq_reserve({"A": 1})["A"]

    assert base == 0 and base2 == 5
    used = {seq_at(base, i) for i in range(1, 6)}
    assert seq_at(base2, 1) not in used                    # 6, a gap-free continuation here
    assert seq_at(base2, 1) == 6


def test_seq_wraps_at_the_int4_limit_and_never_yields_zero(store, path):
    set_seq(path, "A", SEQ_MAX - 1)

    base = store.acm_seq_reserve({"A": 3})["A"]

    got = [seq_at(base, i) for i in (1, 2, 3)]
    assert got == [SEQ_MAX, 1, 2]
    assert stored_seq(path, "A") == 2
    assert all(1 <= s <= SEQ_MAX for s in got)


def test_seq_counter_exactly_at_the_limit_next_is_one(store, path):
    set_seq(path, "A", SEQ_MAX)

    base = store.acm_seq_reserve({"A": 1})["A"]

    assert seq_at(base, 1) == 1 and stored_seq(path, "A") == 1


def test_seq_reserve_a_full_cycle_lands_back_on_the_limit_and_then_one(store, path):
    base = store.acm_seq_reserve({"A": SEQ_MAX})["A"]      # every value 1..SEQ_MAX once

    assert base == 0 and stored_seq(path, "A") == SEQ_MAX
    assert seq_at(base, SEQ_MAX) == SEQ_MAX
    base = store.acm_seq_reserve({"A": 1})["A"]
    assert seq_at(base, 1) == 1 and stored_seq(path, "A") == 1


@pytest.mark.parametrize("bad", [-5, SEQ_MAX + 1, 2 ** 40, "abc", 2.5])
def test_seq_counter_hand_edited_out_of_range_restarts_from_zero(store, path, bad):
    cx = db(path)
    cx.execute("INSERT INTO seq_counter(serial, seq) VALUES(?,?)", ("acm:A", bad))
    cx.commit()
    cx.close()

    base = store.acm_seq_reserve({"A": 2})["A"]

    assert base == 0 and stored_seq(path, "A") == 2


def test_acm_seq_keys_do_not_collide_with_the_other_per_serial_counters(store, path):
    assert store.next_seq("A") == 1 and store.next_seq("A") == 2

    base = store.acm_seq_reserve({"A": 3})["A"]

    assert base == 0                                       # key is "acm:A", not "A"
    assert store.next_seq("A") == 3
