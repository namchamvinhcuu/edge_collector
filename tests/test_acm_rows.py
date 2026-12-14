# -*- coding: utf-8 -*-
"""Tests for the acm measurement-row pipeline (plan acm-edge-upgrade, step 11): the pure row
builder of `acm_rows.py`, `NodeLiveness`, `AcmRows` (RAM deque -> 1 s flush -> durable outbox)
against a REAL Store + REAL AcmNodes, the `AcmNodes.wire/known/blocked_serials` helpers and the
EdgeAgent / /ops wiring. The Store-level half (cap, counters, seq reservation) is in
test_acm_outbox.py.

The Odoo/hub rules are the ORACLE and are copied below as an independent re-statement (never
imported from the code under test): Odoo `pcm_core/models/pcm_event.py::record_many` and the hub
`recRow.valid` (vault Plan acm-edge-upgrade-partE line 25) - row {node, ch, v, ts, q, seq}; `q` only
ok|stale|sim|bad; `ts` exactly `YYYY-MM-DD HH:MM:SS` (UTC); `seq` an int in 1..2^31-1 (a FLOAT seq
makes the whole hub array unreadable); node/ch `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`; `v` a number or
a text. The hub drops a wrong row silently, so a wrong row shape is invisible downstream - these
tests are the only place it is pinned.

Nothing here touches the network, the real .env or var*/: every Store lives in tmp_path, clocks are
fakes, and conftest._no_real_network turns any real socket red."""
import asyncio
import json
import logging
import math
import random
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

import edge_collector.acm_rows as acm_rows
import edge_collector.scheduler as scheduler
from edge_collector.acm_nodes import BLOCKED_STATES, KV_PREFIX, AcmNodes
from edge_collector.acm_rows import (
    BATCH_MAX_BYTES, BATCH_MAX_ROWS, DROP_REASONS, EPOCH_SANE_S, NODE_OFFLINE_S, RETRY_MAX_S,
    SEQ_MAX, TEXT_MAX, AcmRows, NodeLiveness, chunk_rows, drop_blocked, make_row, quality_text,
    seq_after, seq_at, ts_text, value_of)
from edge_collector.config import settings
from edge_collector.scheduler import EdgeAgent
from edge_collector.store import Store

from test_acm_enrol import PEND, _idle_loop, anyio_backend  # noqa: F401  (fixtures for make_rig)
from test_acm_enrol_ui import drawacm_source, make_rig  # noqa: F401  (fixture used by /ops tests)

pytestmark = pytest.mark.anyio

NOW = 1_700_000_000.0                       # 2023-11-14 22:13:20 UTC
NOW_TEXT = "2023-11-14 22:13:20"
ROWS_LOG = "edge.acm.rows"
NODES_LOG = "edge_collector.acm_nodes"
SCHED_LOG = "edge.scheduler"

# ----------------------------------------------------------------------
# Oracle (independent re-statement of the receiver rules)
# ----------------------------------------------------------------------
NAME_ORACLE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
TS_ORACLE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$")
Q_ORACLE = ("ok", "stale", "sim", "bad")


def assert_wire_row(row):
    assert isinstance(row, dict) and set(row) == {"node", "ch", "v", "ts", "q", "seq"}, row
    assert isinstance(row["node"], str) and NAME_ORACLE.fullmatch(row["node"]), row
    assert isinstance(row["ch"], str) and NAME_ORACLE.fullmatch(row["ch"]), row
    assert row["q"] in Q_ORACLE, row
    assert isinstance(row["ts"], str) and TS_ORACLE.match(row["ts"]), row
    parsed = datetime.strptime(row["ts"], "%Y-%m-%d %H:%M:%S")      # a real calendar date
    assert parsed.replace(tzinfo=timezone.utc).timestamp() >= EPOCH_SANE_S, row
    seq = row["seq"]
    assert type(seq) is int and 1 <= seq <= 2 ** 31 - 1, row        # not bool, not float
    v = row["v"]
    if isinstance(v, str):
        assert v and len(v) <= 256, row
    else:
        assert type(v) is float and math.isfinite(v), row
    text = json.dumps(row, allow_nan=False)
    assert text.isascii()
    assert json.loads(text) == row


def read_batches(path):
    """[(id, rows, n_rows, bytes)] straight from sqlite (independent of the Store API)."""
    cx = sqlite3.connect(str(path))
    try:
        data = cx.execute("SELECT id, payload, n_rows, bytes FROM acm_outbox ORDER BY id").fetchall()
    finally:
        cx.close()
    return [(i, json.loads(p), n, b) for i, p, n, b in data]


def outbox_rows(path):
    return [r for _, rows, _, _ in read_batches(path) for r in rows]


def stored_seq(path, node):
    cx = sqlite3.connect(str(path))
    try:
        row = cx.execute("SELECT seq FROM seq_counter WHERE serial=?", ("acm:" + node,)).fetchone()
    finally:
        cx.close()
    return row[0] if row else None


def set_seq(path, node, value):
    cx = sqlite3.connect(str(path))
    cx.execute("INSERT INTO seq_counter(serial, seq) VALUES(?,?) "
               "ON CONFLICT(serial) DO UPDATE SET seq=excluded.seq", ("acm:" + node, value))
    cx.commit()
    cx.close()


def records(caplog, logger, level=logging.ERROR):
    return [r for r in caplog.records if r.name == logger and r.levelno >= level]


@pytest.fixture(autouse=True)
def _acm_rows_settings():
    # conftest._restore_settings_singleton restores the singleton after every test
    settings.acm_serial_prefix = ""
    settings.acm_outbox_max_rows = 0
    settings.main_url = "https://odoo.test"
    settings.acm_url = ""


# ======================================================================
# 1. mapping tables (pure)
# ======================================================================
@pytest.mark.parametrize("v,expected", [
    (1.5, 1.5), (-2.25, -2.25), (0.0, 0.0), (-0.0, -0.0), (3, 3.0), (-7, -7.0), (0, 0.0),
    (True, 1.0), (False, 0.0),
    (2 ** 63, float(2 ** 63)), (2 ** 53 + 1, float(2 ** 53 + 1)), (1.7976931348623157e308, 1.7976931348623157e308),
    (5e-324, 5e-324),
])
def test_value_of_numbers_become_a_finite_float(v, expected):
    value, why = value_of(v, None)

    assert why is None and type(value) is float and value == expected


@pytest.mark.parametrize("v", [float("nan"), float("inf"), float("-inf"), 10 ** 400, -10 ** 400,
                               2 ** 1024])
def test_value_of_non_finite_or_unrepresentable_numbers_are_a_value_drop(v):
    assert value_of(v, None) == (None, "value")


@pytest.mark.parametrize("s", [None, "", "text", "x" * TEXT_MAX, "日本語", "é"])
def test_value_of_does_not_fall_back_to_text_when_v_is_non_finite(s):
    """A bad number is a broken reading: it must NOT be rescued by whatever sits in `s`."""
    for v in (float("nan"), float("inf"), 10 ** 400):
        assert value_of(v, s) == (None, "value")


@pytest.mark.parametrize("v", ["1.5", b"1", [1], {"a": 1}, (1,), object(), 1 + 2j])
def test_value_of_a_non_numeric_v_is_a_drop_even_with_valid_text(v):
    assert value_of(v, "valid text") == (None, "value")


def test_value_of_text_is_used_only_when_v_is_none():
    assert value_of(None, "hello") == ("hello", None)
    assert value_of(None, "x" * TEXT_MAX) == ("x" * TEXT_MAX, None)
    assert value_of(None, "日本語é") == ("日本語é", None)
    assert value_of(1.5, "ignored text") == (1.5, None)             # v wins over s


@pytest.mark.parametrize("s", ["", "x" * (TEXT_MAX + 1), "\ud800", "ok\udfff", 5, 1.5, b"x", [],
                               None, True])
def test_value_of_bad_text_is_dropped(s):
    assert value_of(None, s) == (None, "value")


@pytest.mark.parametrize("q,expected", [
    (None, "ok"), (0, "ok"), (1, "stale"), (2, "bad"), (8, "sim"),
    (3, "bad"), (4, "bad"), (7, "bad"), (9, "bad"), (-1, "bad"), (255, "bad"), (10 ** 9, "bad"),
    (True, "bad"), (False, "bad"), ("0", "bad"), ("ok", "bad"), ("", "bad"),
    (0.0, "bad"), (1.0, "bad"), (float("nan"), "bad"), ([], "bad"), ({}, "bad"), (b"\x00", "bad"),
])
def test_quality_text_maps_the_legacy_codes_and_everything_else_is_bad(q, expected):
    assert quality_text(q) == expected


@pytest.mark.parametrize("ts,expected", [
    (NOW, NOW_TEXT),
    (int(NOW), NOW_TEXT),
    (NOW + 0.999, NOW_TEXT),                                  # sub-second truncated, not rounded
    (EPOCH_SANE_S, "2020-09-13 12:26:40"),
    (1_700_000_000.5, NOW_TEXT),
    (NOW + 86400, "2023-11-15 22:13:20"),                     # exactly arrival + 1 day: as given
])
def test_ts_text_converts_epoch_seconds_to_utc_text(ts, expected):
    assert ts_text(ts, NOW) == expected


def test_ts_text_last_representable_second_of_year_9999_is_kept_when_the_arrival_is_that_late():
    # F7 moved this case: with NOW as arrival, 253402300799 is a far-future ts and gets the arrival
    # time; the conversion itself is still pinned here with an arrival time next to it.
    assert ts_text(253402300799, 253402300000.0) == "9999-12-31 23:59:59"
    assert ts_text(253402300800, 253402300800.0) is None             # year 10000: not representable


def test_ts_text_has_no_t_z_or_fraction():
    text = ts_text(1_700_000_123.456, NOW)

    assert TS_ORACLE.match(text) and "T" not in text and "Z" not in text and "." not in text


@pytest.mark.parametrize("ts", [None, 0, 0.0, 1, 59, 1_599_999_999, 1_599_999_999.9, -1, -1e12,
                                float("-inf"),
                                # F7: a NUMBER beyond arrival + 1 day is a clock fault, not a drop
                                float("inf"), 253402300800, 1e30, 2 ** 70, 10 ** 400, 1e300,
                                4102444800])
def test_ts_text_missing_or_insane_ts_uses_the_arrival_time(ts):
    assert ts_text(ts, NOW) == NOW_TEXT
    assert ts_text(ts, NOW + 3600) == "2023-11-14 23:13:20"       # really the fallback, not a constant


@pytest.mark.parametrize("fallback", [None, 0, 0.0, 5.0, 1_599_999_999.0, float("nan"),
                                      float("inf"), float("-inf"), "x", True, 253402300800, 1e30])
@pytest.mark.parametrize("ts", [None, 0, 100])
def test_ts_text_when_the_arrival_time_is_itself_unusable_the_row_is_dropped(ts, fallback):
    # a node ts that needs the arrival time (None / 0 / below sane) and an arrival time that cannot
    # stand in for it -> drop. (A SANE node ts is judged by the next tests, not dropped.)
    assert ts_text(ts, fallback) is None


@pytest.mark.parametrize("arrival", [None, 0, 0.0, 5.0, 1000.0, 1_599_999_999.0, float("nan"),
                                     float("inf"), float("-inf"), "x", True, b"1", [], {}])
def test_ts_text_a_sane_node_ts_is_kept_as_given_whatever_the_arrival_clock_is(arrival):
    """Round 3 (`clock_ok`): the upper bound is judged only against a TRUSTWORTHY arrival time (a
    finite number >= EPOCH_SANE_S). An unusable edge clock (1970 at boot, NaN, a non-number) must
    not turn a node's correct ts into the casualty: before round 3 a 1970 clock dropped it."""
    assert ts_text(NOW, arrival) == NOW_TEXT
    assert ts_text(float(EPOCH_SANE_S), arrival) == "2020-09-13 12:26:40"


@pytest.mark.parametrize("arrival", [None, 5.0, 1000.0, 1_599_999_999.0, float("nan"), float("inf"),
                                     float("-inf"), "x"])
def test_ts_text_with_an_unusable_arrival_clock_a_far_future_ts_is_not_judged(arrival):
    """Deliberate consequence (round 3): with no trustworthy 'now' the +1 day bound cannot be
    applied, so a sane-looking far-future ts is emitted as given (unreachable with time.time())."""
    assert ts_text(4102444800, arrival) == "2100-01-01 00:00:00"


@pytest.mark.parametrize("arrival", [None, 5.0, 1000.0, float("nan"), float("inf"), "x"])
@pytest.mark.parametrize("ts", [float("inf"), 253402300800, 1e30, 2 ** 70, float("nan")])
def test_ts_text_with_an_unusable_arrival_clock_a_non_representable_ts_is_dropped(ts, arrival):
    assert ts_text(ts, arrival) is None                           # cannot be replaced: dropped


@pytest.mark.parametrize("ts", [float("nan"), True, "1700000000", "x",
                                b"1700000000", [1_700_000_000], (1_700_000_000,),
                                {"t": 1}])
def test_ts_text_nan_bool_text_and_containers_are_dropped(ts):
    assert ts_text(ts, NOW) is None


def test_ts_text_sane_boundary_is_exact():
    assert ts_text(EPOCH_SANE_S - 1, NOW) == NOW_TEXT              # insane -> arrival time
    assert ts_text(EPOCH_SANE_S, NOW) == "2020-09-13 12:26:40"     # sane -> itself


def test_make_row_happy_path_has_exactly_the_pre_seq_keys():
    row, why = make_row("N-1", "temp", 21.5, None, 0, NOW, NOW + 5)

    assert why is None
    assert row == {"node": "N-1", "ch": "temp", "v": 21.5, "ts": NOW_TEXT, "q": "ok"}
    assert "seq" not in row


def test_make_row_text_value_and_missing_ts_uses_arrival():
    row, why = make_row("N", "state", None, "RUN", 8, None, NOW)

    assert why is None
    assert row == {"node": "N", "ch": "state", "v": "RUN", "ts": NOW_TEXT, "q": "sim"}


BAD_NAMES = ["", "-x", ".x", "_x", "a b", "a\n", "x\n", "é", "日本", "a" * 65, "a/b", "a:b", "\ud800",
             None, 5, 1.5, b"ab", ["a"], True]


@pytest.mark.parametrize("bad", BAD_NAMES)
def test_make_row_bad_node_or_channel_name_is_unmapped(bad):
    assert make_row(bad, "ch", 1.0, None, 0, NOW, NOW) == (None, "unmapped")
    assert make_row("node", bad, 1.0, None, 0, NOW, NOW) == (None, "unmapped")


@pytest.mark.parametrize("good", ["a", "A", "0", "a" * 64, "a.b-c_d", "A1._-z"])
def test_make_row_accepts_names_the_hub_accepts(good):
    row, why = make_row(good, good, 1.0, None, 0, NOW, NOW)

    assert why is None and row["node"] == good and row["ch"] == good


def test_make_row_reason_precedence_is_unmapped_then_value_then_ts():
    assert make_row("-bad", "c", float("nan"), None, 0, 0, 0) == (None, "unmapped")
    assert make_row("n", "c", float("nan"), None, 0, "junk", NOW) == (None, "value")
    assert make_row("n", "c", 1.0, None, 0, float("nan"), NOW) == (None, "ts")
    assert set(DROP_REASONS) == {"unmapped", "value", "ts", "ram"}


def test_make_row_nan_value_does_not_fall_back_to_text():
    assert make_row("n", "c", float("nan"), "fallback text", 0, NOW, NOW) == (None, "value")


@pytest.mark.parametrize("last,count,expected", [
    (0, 1, 1), (0, 5, 5), (5, 3, 8), (SEQ_MAX - 1, 1, SEQ_MAX), (SEQ_MAX, 1, 1),
    (SEQ_MAX - 1, 2, 1), (SEQ_MAX - 1, 3, 2), (SEQ_MAX, SEQ_MAX, SEQ_MAX), (SEQ_MAX, 2, 2),
    (0, SEQ_MAX, SEQ_MAX), (0, SEQ_MAX + 1, 1),
])
def test_seq_after_wraps_within_one_to_the_int4_limit(last, count, expected):
    assert seq_after(last, count) == expected
    assert seq_at(last, count) == expected


def test_seq_never_yields_zero_or_leaves_the_range_around_the_wrap():
    for last in range(SEQ_MAX - 4, SEQ_MAX + 1):
        seqs = [seq_at(last, i) for i in range(1, 10)]
        assert all(1 <= s <= SEQ_MAX for s in seqs), (last, seqs)
        assert 0 not in seqs
        # consecutive unless it wraps SEQ_MAX -> 1
        for a, b in zip(seqs, seqs[1:]):
            assert b == (a + 1 if a < SEQ_MAX else 1)
        assert seq_after(last, 9) == seqs[-1]


# ======================================================================
# 2. seeded property-style fuzz
# ======================================================================
def arb(rng):
    """An arbitrary value of any type the network / a driver could ever hand us."""
    k = rng.randrange(16)
    if k == 0:
        return None
    if k == 1:
        return rng.choice([True, False])
    if k == 2:
        return rng.randint(-20, 20)
    if k == 3:
        return rng.choice([10 ** 400, -10 ** 400, 2 ** 31, 2 ** 63, 2 ** 1023, 2 ** 1024, -2 ** 64])
    if k == 4:
        return rng.choice([float("nan"), float("inf"), float("-inf"), -0.0, 1e308, 5e-324,
                           1.7976931348623157e308])
    if k == 5:
        return rng.uniform(-1e12, 1e12)
    if k == 6:
        return rng.choice(["", " ", "a", "x" * TEXT_MAX, "x" * (TEXT_MAX + 1), "\ud800", "a\x00b",
                           "é" * 100, "日本語", "\U0001F600", "line\nbreak", "\udfffz", "NaN"])
    if k == 7:
        return rng.uniform(1.5e9, 1.9e9)
    if k == 8:
        return rng.randint(1_599_999_990, 1_600_000_010)
    if k == 9:
        return rng.choice([b"x", bytearray(b"y"), [], [1], {}, {"a": 1}, (1,), object(), 1 + 2j, {1}])
    if k == 10:
        return rng.randint(1_600_000_000, 4_000_000_000)
    if k == 11:
        return rng.choice([253402300799, 253402300800, 1e30, 2 ** 70, -1, 0, 0.0, 1e300])
    if k == 12:
        return rng.randint(0, 12)
    if k == 13:
        return rng.choice([0, 1, 2, 8, None, 3, True])            # skewed to real quality codes
    if k == 14:
        return rng.random() * 100
    return rng.choice(["0", "ok", "1", "8", "2.5", "1e3"])


def arb_name(rng):
    k = rng.randrange(6)
    alphabet = "abcXYZ019._-"
    if k <= 2:
        n = rng.choice([1, 2, 8, 63, 64])
        return rng.choice("aZ09") + "".join(rng.choice(alphabet) for _ in range(n - 1))
    if k == 3:
        return rng.choice(["", "-x", "a b", "x" * 65, "é", "a\n", "\ud800"])
    return arb(rng)


def arb_clock(rng):
    """An arrival time: a NUMBER by contract (`time.time()`), but a broken one is possible
    (unsynced boot clock, NaN). A non-number arrival time is covered by its own test."""
    return rng.choice([NOW, NOW, NOW, 0.0, 5.0, float("nan"), 1e30, float("inf"), float("-inf"),
                       1_599_999_999.0, 253402300800.0, 253402300000.0,
                       rng.uniform(1.5e9, 1.9e9), rng.randint(1_600_000_000, 4_000_000_000)])


def ts_oracle(ts, now):
    """Independent restatement of the ts rule (F7) - a different route to the same answer than
    `ts_text` (calendar arithmetic from the epoch instead of `fromtimestamp`, `type()` checks
    instead of isinstance): None / a number below EPOCH_SANE_S is replaced by the arrival time, and
    so is a number above arrival + 1 day BUT ONLY when the arrival time is itself trustworthy (a
    finite number >= EPOCH_SANE_S: round 3 `clock_ok`; an unusable edge clock never judges a
    node's ts); anything else that is not a number is dropped; the result must be a finite second
    count >= EPOCH_SANE_S that fits year 1..9999."""
    def is_num(x):
        return type(x) in (int, float)
    clock_ok = is_num(now) and abs(now) < float("inf") and now >= 1_600_000_000     # NaN -> False
    if ts is None or (is_num(ts) and (ts < 1_600_000_000 or (clock_ok and ts > now + 86400))):
        ts = now
    if not is_num(ts) or ts != ts or ts in (float("inf"), float("-inf")) or ts < 1_600_000_000:
        return None
    try:
        moment = datetime(1970, 1, 1) + timedelta(seconds=int(ts))
    except OverflowError:
        return None
    return moment.strftime("%Y-%m-%d %H:%M:%S")


@pytest.mark.parametrize("seed", [1, 2, 3, 20261214])
def test_fuzz_the_ts_rule_matches_an_independent_oracle(seed):
    rng = random.Random(seed)
    seen = {"given": 0, "arrival": 0, "dropped": 0}
    for _ in range(12_000):
        now, ts = arb_clock(rng), arb(rng)
        if isinstance(now, float) and rng.random() < 0.3:        # dense around the new upper bound
            ts = now + rng.choice([86399, 86400, 86400.5, 86401, 86400 + 1e-3, -86400])
        expected = ts_oracle(ts, now)

        row, why = make_row("N", "c", 1.0, None, 0, ts, now)

        if expected is None:
            assert row is None and why == "ts", (ts, now)
            seen["dropped"] += 1
        else:
            assert why is None and row["ts"] == expected, (ts, now, row, expected)
            clock_ok = abs(now) < float("inf") and now >= 1_600_000_000
            given = type(ts) in (int, float) and 1_600_000_000 <= ts and (not clock_ok or ts <= now + 86400)
            seen["given" if given else "arrival"] += 1
    assert min(seen.values()) > 50, seen                         # every branch really exercised


@pytest.mark.parametrize("seed", [1, 2, 3, 20261214])
def test_fuzz_builder_can_only_emit_rows_the_hub_accepts(seed):
    rng = random.Random(seed)
    accepted, rejected = [], {}
    for _ in range(12_000):
        now = arb_clock(rng)
        row, why = make_row(arb_name(rng), arb_name(rng), arb(rng), arb(rng), arb(rng), arb(rng), now)
        if row is None:
            assert why in ("unmapped", "value", "ts"), why
            rejected[why] = rejected.get(why, 0) + 1
        else:
            assert why is None and "seq" not in row
            accepted.append(row)
    assert len(accepted) > 200 and set(rejected) == {"unmapped", "value", "ts"}   # not vacuous

    last = rng.choice([0, 1, SEQ_MAX - 3, SEQ_MAX - 1, SEQ_MAX, rng.randint(0, SEQ_MAX)])
    for i, row in enumerate(accepted, 1):
        row["seq"] = seq_at(last, i)
    for row in accepted:
        assert_wire_row(row)
    batches = chunk_rows(accepted, max_rows=rng.choice([1, 7, 100, BATCH_MAX_ROWS]),
                         max_bytes=rng.choice([400, 5000, BATCH_MAX_BYTES]))
    back = []
    for payload, n, size in batches:
        assert payload.isascii() and size == len(payload)
        decoded = json.loads(payload)
        assert len(decoded) == n and n >= 1
        back += decoded
    assert back == accepted                                          # nothing lost, same order


def test_fuzz_through_the_real_pipeline_every_stored_row_is_valid_and_nothing_vanishes(tmp_path):
    rng = random.Random(77)
    rig = Rig(tmp_path)
    serials = ["S%d" % i for i in range(6)] + ["-bad", "a b", "x" * 70]
    chans = ["ch%d" % i for i in range(5)] + ["", "Ch A", "日本", "x" * 200]
    added = 0
    for _ in range(4000):
        serial = rng.choice(serials + [None, 5, "\ud800"])
        ch = rng.choice(chans + [None, 7, "\ud800"])
        rig.nodes.observe(serial, ch)
        before = len(rig.rows._pending)
        rig.rows.add(serial, ch, arb(rng), arb(rng), arb(rng), arb(rng))
        added += len(rig.rows._pending) - before
    assert added > 500

    for _ in range(1000):                                            # drain (cap per beat)
        rig.mono += 100
        assert rig.rows.flush() is True
        if not rig.rows._pending:
            break

    stored = outbox_rows(rig.path)
    for row in stored:
        assert_wire_row(row)
    dropped = sum(v for k, v in rig.rows.dropped.items() if k != "ram")
    assert len(stored) + dropped == added                            # conservation: no silent loss
    assert rig.rows.dropped["ram"] == 0


# ======================================================================
# 3. chunk_rows
# ======================================================================
def make_rows(n, text_len=None, start=1):
    rows = []
    for i in range(start, start + n):
        v = float(i) if text_len is None else ("t" * text_len)
        rows.append({"node": "N1", "ch": "c1", "v": v, "ts": NOW_TEXT, "q": "ok", "seq": i})
    return rows


def test_chunk_rows_empty_input_gives_no_batches():
    assert chunk_rows([]) == []


def test_chunk_rows_one_row_is_one_batch_with_exact_accounting():
    rows = make_rows(1)

    [(payload, n, size)] = chunk_rows(rows)

    assert n == 1 and size == len(payload) and json.loads(payload) == rows


@pytest.mark.parametrize("n,expected", [(1, [1]), (3999, [3999]), (4000, [4000]),
                                        (4001, [4000, 1]), (8000, [4000, 4000]),
                                        (8001, [4000, 4000, 1])])
def test_chunk_rows_row_limit_is_4000(n, expected):
    batches = chunk_rows(make_rows(n))

    assert [b[1] for b in batches] == expected
    assert BATCH_MAX_ROWS == 4000


def test_chunk_rows_byte_limit_splits_long_text_rows():
    rows = make_rows(3000, text_len=TEXT_MAX)

    batches = chunk_rows(rows)

    assert len(batches) > 1
    for payload, n, size in batches:
        assert size == len(payload) and len(json.loads(payload)) == n
        assert n <= BATCH_MAX_ROWS


def test_chunk_rows_never_exceeds_max_bytes_even_at_the_exact_boundary():
    """REGRESSION candidate: a batch is documented as <= max_bytes. The running size counts each
    row plus a comma, but the final payload also carries the closing bracket (len = counted + 1),
    so a batch that exactly fills the budget comes out one byte over."""
    rows = make_rows(10)
    five = len("[" + ",".join(json.dumps(r, separators=(",", ":")) for r in rows[:5]) + "]")

    for limit in (five - 1, five, five + 1, 400, 1000):
        for payload, n, size in chunk_rows(rows, max_bytes=limit):
            assert size == len(payload)
            assert size <= limit or n == 1, (limit, n, size)


def test_chunk_rows_a_single_row_over_the_byte_limit_still_ships_alone():
    rows = make_rows(3, text_len=200)

    batches = chunk_rows(rows, max_bytes=10)

    assert [b[1] for b in batches] == [1, 1, 1]


def test_chunk_rows_max_rows_one():
    assert [b[1] for b in chunk_rows(make_rows(5), max_rows=1)] == [1, 1, 1, 1, 1]


@pytest.mark.parametrize("max_rows,max_bytes", [(BATCH_MAX_ROWS, BATCH_MAX_BYTES), (7, BATCH_MAX_BYTES),
                                                (BATCH_MAX_ROWS, 900), (13, 1500), (1, 50)])
def test_chunk_rows_concatenation_keeps_order_and_loses_nothing(max_rows, max_bytes):
    rng = random.Random(max_rows * 31 + max_bytes)
    rows = []
    for i in range(1, 2501):
        v = float(i) if rng.random() < 0.6 else "x" * rng.randint(1, TEXT_MAX)
        rows.append({"node": "N1", "ch": "c1", "v": v, "ts": NOW_TEXT, "q": "ok", "seq": i})

    batches = chunk_rows(rows, max_rows=max_rows, max_bytes=max_bytes)

    back, total = [], 0
    for payload, n, size in batches:
        assert payload.isascii() and size == len(payload)
        decoded = json.loads(payload)
        assert len(decoded) == n and 1 <= n <= max_rows
        assert size <= max_bytes or n == 1
        back += decoded
        total += n
    assert back == rows and total == len(rows)


def test_chunk_rows_refuses_non_finite_numbers_instead_of_writing_nan():
    with pytest.raises(ValueError):
        chunk_rows([{"node": "N", "ch": "c", "v": float("nan"), "ts": NOW_TEXT, "q": "ok", "seq": 1}])


# ======================================================================
# drop_blocked
# ======================================================================
def test_drop_blocked_nothing_blocked_returns_the_same_rows():
    rows = make_rows(3)

    kept, dropped = drop_blocked(rows, set())

    assert kept is rows and dropped == 0
    assert drop_blocked(rows, None) == (rows, 0)


def test_drop_blocked_removes_only_blocked_nodes_and_counts():
    rows = [{"node": "A", "seq": 1}, {"node": "B", "seq": 2}, {"node": "A", "seq": 3},
            {"node": "C", "seq": 4}]

    kept, dropped = drop_blocked(rows, {"A", "C"})

    assert kept == [{"node": "B", "seq": 2}] and dropped == 3


def test_drop_blocked_keeps_what_it_cannot_judge():
    rows = [{"node": "A"}, "junk", 5, {"no_node": 1}, None]

    kept, dropped = drop_blocked(rows, {"A"})

    assert kept == ["junk", 5, {"no_node": 1}, None] and dropped == 1


# ======================================================================
# 7. NodeLiveness
# ======================================================================
class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


def test_liveness_online_on_first_good_reading_and_change_delivered_once():
    clock = FakeClock()
    live = NodeLiveness(offline_s=30.0, clock=clock)
    assert live.snapshot() == {} and live.drain_changes() == []

    live.note_good("A")

    assert live.snapshot() == {"A": True}
    assert live.drain_changes() == [("A", True)]
    assert live.drain_changes() == []                                 # delivered once
    live.note_good("A")                                               # still online: no new change
    assert live.drain_changes() == []


def test_liveness_goes_offline_after_exactly_offline_s_not_before():
    clock = FakeClock()
    live = NodeLiveness(offline_s=30.0, clock=clock)
    live.note_good("A")
    live.drain_changes()

    clock.t += 29.999
    live.tick()
    assert live.snapshot() == {"A": True} and live.drain_changes() == []
    clock.t += 0.001                                                   # exactly 30.0 s since
    live.tick()

    assert live.snapshot() == {"A": False}
    assert live.drain_changes() == [("A", False)]
    live.tick()
    assert live.drain_changes() == []                                  # offline reported once


def test_liveness_a_good_reading_restarts_the_window():
    clock = FakeClock()
    live = NodeLiveness(offline_s=30.0, clock=clock)
    live.note_good("A")
    clock.t += 20
    live.note_good("A")
    clock.t += 20                                                      # 40 s since the first, 20 since last
    live.tick()

    assert live.snapshot() == {"A": True}
    clock.t += 10
    live.tick()
    assert live.snapshot() == {"A": False}


def test_liveness_back_online_after_offline_is_a_new_change():
    clock = FakeClock()
    live = NodeLiveness(offline_s=5.0, clock=clock)
    live.note_good("A")
    clock.t += 5
    live.tick()
    live.drain_changes()

    live.note_good("A")

    assert live.snapshot() == {"A": True} and live.drain_changes() == [("A", True)]


def test_liveness_undrained_flaps_collapse_to_the_latest_state_per_node():
    clock = FakeClock()
    live = NodeLiveness(offline_s=5.0, clock=clock)
    live.note_good("B")
    live.note_good("A")
    clock.t += 5
    live.tick()                                                        # both offline, undrained
    live.note_good("A")                                                # A back online

    assert live.drain_changes() == [("A", True), ("B", False)]         # latest each, sorted by serial


def test_liveness_forget_removes_every_trace():
    clock = FakeClock()
    live = NodeLiveness(offline_s=5.0, clock=clock)
    live.note_good("A")
    live.note_good("B")

    live.forget("A")
    live.forget("never-seen")                                          # harmless

    assert live.snapshot() == {"B": True}
    assert live.drain_changes() == [("B", True)]
    clock.t += 100
    live.tick()
    assert live.snapshot() == {"B": False}                             # A was forgotten: no event
    live.note_good("A")
    assert live.snapshot() == {"B": False, "A": True}


def test_liveness_snapshot_is_a_copy():
    live = NodeLiveness(clock=FakeClock())
    live.note_good("A")

    live.snapshot()["A"] = False

    assert live.snapshot() == {"A": True}


def test_liveness_default_window_is_the_design_value():
    assert NODE_OFFLINE_S == 30.0
    assert NodeLiveness(clock=FakeClock())._offline_s == 30.0


# ======================================================================
# AcmRows rig
# ======================================================================
class Rig:
    """Real Store (file) + real AcmNodes + AcmRows with fake wall/monotonic clocks. `reopen()` is a
    process restart on the same SQLite file."""

    def __init__(self, tmp_path, name="rows.db", seed=None):
        self.path = tmp_path / name
        self.wall = NOW
        self.mono = 1000.0
        self.seed = seed
        self._open()

    def _open(self):
        self.store = Store(self.path)
        if self.seed is not None:
            self.seed(self.store)
            self.seed = None
        self.nodes = AcmNodes(self.store, clock=lambda: self.wall)
        self.rows = AcmRows(self.store, self.nodes, clock=lambda: self.wall, mono=lambda: self.mono)

    def reopen(self):
        self._open()
        return self.rows

    def feed(self, serial, ch, v=1.0, s=None, q=0, ts=None):
        self.nodes.observe(serial, ch)
        self.rows.add(serial, ch, v, s, q, ts)

    def pending_values(self):
        return [item[2] for item in self.rows._pending]


@pytest.fixture
def rig(tmp_path):
    return Rig(tmp_path)


class Push:
    """Wrap `store.acm_outbox_push`: records calls, runs `hook(batches)` first (it may raise)."""

    def __init__(self, rig, monkeypatch):
        self.real = rig.store.acm_outbox_push
        self.calls = []
        self.hook = None
        monkeypatch.setattr(rig.store, "acm_outbox_push", self)

    def __call__(self, batches, max_rows=0):
        self.calls.append((list(batches), max_rows))
        if self.hook is not None:
            self.hook(batches)
        return self.real(batches, max_rows=max_rows)


def boom(*args, **kwargs):
    raise sqlite3.OperationalError("disk I/O error")


# ======================================================================
# AcmRows: happy path, shape, durability
# ======================================================================
def test_flush_moves_readings_into_one_batch_with_the_exact_wire_shape(rig):
    rig.feed("Boiler", "Temp C", 21.5, None, 0, NOW - 60)
    rig.feed("Boiler", "Temp C", 22.5, None, 1, NOW - 30)
    rig.feed("Pump", "state", None, "RUN", 8, None)
    assert rig.rows.flush() is True

    batches = read_batches(rig.path)

    assert len(batches) == 1
    _, rows, n_rows, size = batches[0]
    assert n_rows == len(rows) == 3
    assert rows == [
        {"node": "Boiler", "ch": "temp_c", "v": 21.5, "ts": "2023-11-14 22:12:20", "q": "ok", "seq": 1},
        {"node": "Boiler", "ch": "temp_c", "v": 22.5, "ts": "2023-11-14 22:12:50", "q": "stale", "seq": 2},
        {"node": "Pump", "ch": "state", "v": "RUN", "ts": NOW_TEXT, "q": "sim", "seq": 1},
    ]
    for row in rows:
        assert_wire_row(row)
    cx = sqlite3.connect(str(rig.path))
    assert cx.execute("SELECT bytes FROM acm_outbox").fetchone()[0] == size
    cx.close()


def test_flush_applies_the_serial_prefix_to_the_node_name(rig):
    settings.acm_serial_prefix = "EDGE-"
    rig.feed("Boiler", "t")

    assert rig.rows.flush() is True

    [row] = outbox_rows(rig.path)
    assert row["node"] == "EDGE-Boiler" and row["ch"] == "t"


def test_flush_reports_and_clears_the_ram_queue(rig):
    rig.feed("N", "a")
    rig.feed("N", "a")
    assert rig.rows.view()["pending"] == 2

    assert rig.rows.flush() is True

    view = rig.rows.view()
    assert view["pending"] == 0 and view["rows"] == 2 and view["batches"] == 1
    assert view["error"] == ""
    assert rig.rows.flush() is True                                    # nothing to do is fine


def test_view_has_the_documented_keys(rig):
    view = rig.rows.view()

    assert set(view) == {"batches", "rows", "bytes", "dropped", "oldest_age_s", "pending", "error",
                         "discarded"}
    assert set(view["discarded"]) == set(DROP_REASONS)
    assert view["error"] == "" and view["oldest_age_s"] is None


def test_flushed_rows_survive_reopening_the_store(rig):
    for i in range(5):
        rig.feed("N", "a", float(i))
    rig.rows.flush()

    rig.reopen()

    stats = rig.store.acm_outbox_stats()
    assert (stats["batches"], stats["rows"]) == (1, 5)
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0, 2.0, 3.0, 4.0]
    [got] = rig.store.acm_outbox_oldest(10, 10 ** 9)
    assert [r["seq"] for r in got["rows"]] == [1, 2, 3, 4, 5]


def test_readings_survive_a_restart_with_unchanged_names_and_continuing_seq(rig):
    settings.acm_serial_prefix = "P-"
    rig.feed("N", "Temp")
    rig.rows.flush()
    settings.acm_serial_prefix = "OTHER-"                              # changed between runs
    rig.reopen()

    rig.feed("N", "Temp")
    rig.feed("M", "Temp")                                              # a node first seen AFTER
    assert rig.rows.flush() is True

    names = [(r["node"], r["ch"], r["seq"]) for r in outbox_rows(rig.path)]
    assert names == [("P-N", "temp", 1), ("P-N", "temp", 2), ("P-M", "temp", 1)]


def test_names_are_on_disk_before_the_outbox_row_exists(rig, monkeypatch):
    """Persist-before-use: when the outbox push runs, a SECOND connection already sees the Odoo
    serial, the channel code, the frozen prefix and the reserved seq - never the reverse."""
    settings.acm_serial_prefix = "P-"
    rig.feed("Boiler", "Temp C")
    rig.feed("Boiler", "Temp C")
    seen = {}

    def spy(batches):
        other = Store(rig.path)
        nodes, chmap = other.acm_nodes_load()
        seen["nodes"] = {n[0]: n[1] for n in nodes}
        seen["chmap"] = {(c[0], c[1]): c[2] for c in chmap}
        seen["prefix"] = other.kv_get(KV_PREFIX)
        seen["rows_on_disk"] = other.acm_outbox_stats()["rows"]
        seen["seq"] = stored_seq(rig.path, "P-Boiler")
        seen["sent"] = [r for payload, _, _ in batches for r in json.loads(payload)]

    push = Push(rig, monkeypatch)
    push.hook = spy
    assert rig.rows.flush() is True

    assert seen["rows_on_disk"] == 0                                   # push had not happened yet
    assert seen["nodes"] == {"Boiler": "P-Boiler"}
    assert seen["chmap"] == {("Boiler", "Temp C"): "temp_c"}
    assert seen["prefix"] == {"prefix": "P-"}
    assert seen["seq"] == 2                                            # reservation already persisted
    assert {(r["node"], r["ch"]) for r in seen["sent"]} == {("P-Boiler", "temp_c")}


def test_flush_fails_closed_when_the_node_names_cannot_be_stored(rig, monkeypatch):
    for i in range(4):
        rig.feed("N", "a", float(i))
    push = Push(rig, monkeypatch)
    monkeypatch.setattr(rig.nodes, "flush", lambda: False)

    assert rig.rows.flush() is False

    assert push.calls == []                                            # nothing written to the outbox
    assert rig.rows.view()["error"] == "cannot store node names"
    assert rig.pending_values() == [0.0, 1.0, 2.0, 3.0]                # requeued, original order
    assert read_batches(rig.path) == []
    assert stored_seq(rig.path, "N") is None                           # no seq burnt either


def test_a_real_name_write_failure_keeps_the_readings_and_recovers(rig, monkeypatch):
    for i in range(3):
        rig.feed("N", "a", float(i))
    monkeypatch.setattr(rig.store, "acm_nodes_save", boom)

    assert rig.rows.flush() is False

    assert rig.rows.view()["error"] == "cannot store node names"
    assert rig.pending_values() == [0.0, 1.0, 2.0] and read_batches(rig.path) == []
    monkeypatch.undo()
    rig.mono += RETRY_MAX_S
    assert rig.rows.flush() is True
    assert rig.rows.view()["error"] == "" and rig.rows.view()["pending"] == 0
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0, 2.0]
    assert Store(rig.path).acm_nodes_load()[0][0][1] == "N"            # names reached the disk


def test_a_failing_push_requeues_in_the_original_order_and_writes_nothing(rig, monkeypatch):
    for i in range(6):
        rig.feed("N", "a", float(i))
    monkeypatch.setattr(rig.store, "acm_outbox_push", boom)

    assert rig.rows.flush() is False

    assert rig.rows.view()["error"] == "cannot write acm outbox"
    assert rig.pending_values() == [float(i) for i in range(6)]
    assert read_batches(rig.path) == []
    assert rig.rows.view()["rows"] == 0


def test_discard_counters_are_not_inflated_by_a_failed_flush_that_is_retried(rig, monkeypatch):
    """A flush that builds rows and then fails at the outbox is retried with the SAME readings; a
    reading dropped at build time (here a NaN) must be counted once, not once per attempt."""
    rig.feed("N", "a", float("nan"))                                   # dropped at build time: value
    rig.feed("N", "a", 1.0)
    push = Push(rig, monkeypatch)
    push.hook = boom

    for _ in range(3):                                                 # three failed attempts
        rig.mono += RETRY_MAX_S + 1
        assert rig.rows.flush() is False
    push.hook = None
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True

    assert [r["v"] for r in outbox_rows(rig.path)] == [1.0]
    assert rig.rows.dropped["value"] == 1                              # one NaN reading, one count


def test_requeue_keeps_the_batch_ahead_of_readings_added_while_the_flush_was_running(
        rig, monkeypatch):
    """Premise (b): readings popped for a flush are put back in FRONT of whatever a paho thread
    appended meanwhile (simulated by `add` from inside the push)."""
    for i in range(4):
        rig.feed("N", "a", float(i))
    push = Push(rig, monkeypatch)

    def late_arrivals_then_fail(batches):
        rig.rows.add("N", "a", 100.0, None, 0, None)
        rig.rows.add("N", "a", 101.0, None, 0, None)
        raise sqlite3.OperationalError("disk I/O error")

    push.hook = late_arrivals_then_fail

    assert rig.rows.flush() is False

    assert rig.pending_values() == [0.0, 1.0, 2.0, 3.0, 100.0, 101.0]
    push.hook = None
    rig.mono += RETRY_MAX_S
    assert rig.rows.flush() is True
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0, 2.0, 3.0, 100.0, 101.0]


def test_a_seq_reserved_by_a_failed_push_is_a_gap_never_reused(rig, monkeypatch):
    for i in range(3):
        rig.feed("N", "a", float(i))
    push = Push(rig, monkeypatch)
    push.hook = boom
    assert rig.rows.flush() is False
    assert stored_seq(rig.path, "N") == 3                              # reserved before the push

    push.hook = None
    rig.mono += RETRY_MAX_S
    assert rig.rows.flush() is True

    assert [r["seq"] for r in outbox_rows(rig.path)] == [4, 5, 6]      # gap 1..3, no reuse


def test_a_crash_between_reserve_and_push_leaves_a_gap_after_restart(rig, monkeypatch):
    rig.feed("N", "a", 1.0)
    rig.feed("N", "a", 2.0)
    push = Push(rig, monkeypatch)
    push.hook = boom
    rig.rows.flush()                                                   # "crash": rows never stored

    rig.reopen()                                                       # new process
    rig.feed("N", "a", 3.0)
    assert rig.rows.flush() is True

    assert [(r["v"], r["seq"]) for r in outbox_rows(rig.path)] == [(3.0, 3)]


def test_exception_in_flush_is_logged_once_per_episode(rig, monkeypatch, caplog):
    rig.feed("N", "a")
    monkeypatch.setattr(rig.store, "acm_outbox_push", boom)

    for _ in range(5):
        rig.mono += RETRY_MAX_S + 1
        assert rig.rows.flush() is False

    assert len(records(caplog, ROWS_LOG)) == 1                          # not 5
    monkeypatch.undo()
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True                                    # recovery ends the episode
    rig.feed("N", "a")
    monkeypatch.setattr(rig.store, "acm_outbox_push", boom)
    rig.mono += RETRY_MAX_S + 1
    rig.rows.flush()
    assert len(records(caplog, ROWS_LOG)) == 2                          # a NEW episode logs again


# ----------------------------------------------------------------------
# backoff
# ----------------------------------------------------------------------
def attempts_gaps(rig, push, how_many):
    """Advance the monotonic clock in 0.5 s steps; return the time gap between push attempts."""
    stamps = []
    seen = len(push.calls)
    for _ in range(4000):
        rig.mono += 0.5
        rig.rows.flush()
        if len(push.calls) > seen:
            seen = len(push.calls)
            stamps.append(rig.mono)
            if len(stamps) == how_many + 1:
                break
    return [b - a for a, b in zip(stamps, stamps[1:])]


def test_backoff_gates_the_next_attempt_and_doubles_up_to_the_cap(rig, monkeypatch):
    rig.feed("N", "a")
    push = Push(rig, monkeypatch)
    push.hook = boom
    assert rig.rows.flush() is False and len(push.calls) == 1         # attempt 1 at t=1000

    rig.mono = 1000.99
    assert rig.rows.flush() is False and len(push.calls) == 1         # gated: no attempt, no pop
    assert rig.rows.view()["pending"] == 1
    rig.mono = 1001.0
    assert rig.rows.flush() is False and len(push.calls) == 2         # exactly at the gate
    rig.mono = 1002.99
    rig.rows.flush()
    assert len(push.calls) == 2                                       # next gap is 2 s
    rig.mono = 1003.0
    rig.rows.flush()
    assert len(push.calls) == 3

    gaps = attempts_gaps(rig, push, 8)

    # attempts so far: t=1000 (1 s), 1001 (2 s), 1003 (4 s); the helper starts at the 4th, 1007 (8 s)
    assert gaps == [8.0, 16.0] + [RETRY_MAX_S] * 6


def test_backoff_gated_flush_keeps_accepting_readings_and_recovery_resets_the_delay(
        rig, monkeypatch):
    rig.feed("N", "a", 0.0)
    push = Push(rig, monkeypatch)
    push.hook = boom
    rig.rows.flush()
    rig.mono += 0.5
    rig.feed("N", "a", 1.0)                                            # added while gated
    assert rig.rows.flush() is False and rig.pending_values() == [0.0, 1.0]

    push.hook = None
    rig.mono += RETRY_MAX_S
    assert rig.rows.flush() is True
    assert rig.rows.view()["error"] == ""
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0]

    rig.feed("N", "a", 2.0)                                            # a fresh failure: delay is 1 s again
    push.hook = boom
    start = rig.mono
    assert rig.rows.flush() is False
    rig.mono = start + 1.0
    n = len(push.calls)
    rig.rows.flush()
    assert len(push.calls) == n + 1


# ----------------------------------------------------------------------
# prefix freeze
# ----------------------------------------------------------------------
def test_prefix_is_not_frozen_by_a_flush_with_nothing_to_name(rig):
    rig.nodes.observe("N", "a")                                        # a node exists, no reading queued
    assert rig.rows.flush() is True
    assert rig.store.kv_get(KV_PREFIX) is None

    settings.acm_serial_prefix = "LATE-"
    rig.feed("N", "a")
    assert rig.rows.flush() is True

    assert rig.store.kv_get(KV_PREFIX) == {"prefix": "LATE-"}          # frozen at the FIRST naming flush
    assert outbox_rows(rig.path)[0]["node"] == "LATE-N"


def test_prefix_freezes_at_the_first_flush_and_a_later_change_is_ignored(rig, caplog):
    settings.acm_serial_prefix = "A-"
    rig.feed("N1", "a")
    settings.acm_serial_prefix = "B-"                                  # operator edit before the first flush
    assert rig.rows.flush() is True
    assert rig.store.kv_get(KV_PREFIX) == {"prefix": "B-"}

    settings.acm_serial_prefix = "C-"                                  # after: ignored
    rig.feed("N1", "a")
    rig.feed("N2", "a")                                                # a new node uses the frozen one
    assert rig.rows.flush() is True

    assert [r["node"] for r in outbox_rows(rig.path)] == ["B-N1", "B-N1", "B-N2"]
    assert rig.store.kv_get(KV_PREFIX) == {"prefix": "B-"}
    warnings = [r for r in caplog.records if r.name == NODES_LOG and r.levelno == logging.WARNING
                and "đã đổi" in r.getMessage()]
    assert len(warnings) == 1


def test_an_invalid_prefix_keeps_the_readings_in_ram_and_logs_once_per_value(rig, caplog):
    settings.acm_serial_prefix = "-bad prefix!"
    for i in range(5):
        rig.feed("N", "a", float(i))

    for _ in range(6):
        rig.mono += RETRY_MAX_S + 1
        assert rig.rows.flush() is False

    assert rig.rows.view()["error"] == "serial prefix not usable yet"
    assert rig.pending_values() == [0.0, 1.0, 2.0, 3.0, 4.0]           # kept, in order
    assert read_batches(rig.path) == []
    errs = [r for r in records(caplog, NODES_LOG)]
    assert len(errs) == 1                                              # one per VALUE, not per beat
    assert records(caplog, ROWS_LOG) == []

    settings.acm_serial_prefix = "also bad"                            # a different bad value logs again
    rig.mono += RETRY_MAX_S + 1
    rig.rows.flush()
    assert len(records(caplog, NODES_LOG)) == 2
    rig.mono += RETRY_MAX_S + 1
    rig.rows.flush()
    assert len(records(caplog, NODES_LOG)) == 2

    settings.acm_serial_prefix = "OK-"
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0, 2.0, 3.0, 4.0]
    assert outbox_rows(rig.path)[0]["node"] == "OK-N"
    assert rig.rows.view()["error"] == ""


# ----------------------------------------------------------------------
# what never enters / what is dropped
# ----------------------------------------------------------------------
def test_load_error_drops_and_counts_instead_of_piling_up(rig):
    for i in range(4):
        rig.feed("N", "a", float(i))
    rig.nodes.load_error = True

    assert rig.rows.flush() is True

    view = rig.rows.view()
    assert view["pending"] == 0 and view["discarded"]["unmapped"] == 4
    assert view["error"] == "node table unreadable" and read_batches(rig.path) == []


def test_with_a_node_table_that_never_loaded_readings_do_not_even_enter_the_deque(
        tmp_path, monkeypatch):
    store = Store(tmp_path / "x.db")
    monkeypatch.setattr(store, "acm_nodes_load", boom)
    nodes = AcmNodes(store)
    rows = AcmRows(store, nodes)
    assert nodes.load_error is True

    nodes.observe("N", "a")
    rows.add("N", "a", 1.0, None, 0, None)

    assert rows.view()["pending"] == 0


@pytest.mark.parametrize("serial,ch", [("bad name!", "a"), ("-lead", "a"), ("N", ""), ("N", "x" * 129),
                                       ("N", "\ud800"), (None, "a"), ("N", None), (5, 5), ("", "a"),
                                       ("x" * 65, "a")])
def test_readings_of_nodes_or_channels_observe_rejected_never_enter_the_deque(rig, serial, ch):
    rig.feed(serial, ch)

    assert rig.rows.view()["pending"] == 0
    assert rig.rows.flush() is True and read_batches(rig.path) == []


def test_readings_over_the_node_and_channel_caps_never_enter_the_deque(rig):
    settings.acm_max_nodes = 1
    settings.acm_max_channels = 1
    rig.feed("N1", "a")
    rig.feed("N2", "a")                                                # over the node cap
    rig.feed("N1", "b")                                                # over the channel cap
    rig.feed("N1", "a")

    assert rig.rows.view()["pending"] == 2
    rig.rows.flush()
    assert [(r["node"], r["ch"]) for r in outbox_rows(rig.path)] == [("N1", "a"), ("N1", "a")]


def test_add_without_observe_is_ignored(rig):
    rig.rows.add("never-observed", "a", 1.0, None, 0, None)

    assert rig.rows.view()["pending"] == 0


def test_pending_max_drops_the_new_readings_and_counts_them(rig, monkeypatch):
    monkeypatch.setattr(acm_rows, "PENDING_MAX", 5)
    for i in range(8):
        rig.feed("N", "a", float(i))

    view = rig.rows.view()
    assert view["pending"] == 5 and view["discarded"]["ram"] == 3
    assert rig.pending_values() == [0.0, 1.0, 2.0, 3.0, 4.0]           # the OLD ones are kept
    assert rig.rows.flush() is True
    assert [r["v"] for r in outbox_rows(rig.path)] == [0.0, 1.0, 2.0, 3.0, 4.0]


def test_flush_takes_at_most_flush_max_readings_per_beat_in_order(rig, monkeypatch):
    monkeypatch.setattr(acm_rows, "FLUSH_MAX_READINGS", 4)
    for i in range(10):
        rig.feed("N", "a", float(i))

    assert rig.rows.flush() is True
    assert rig.rows.view()["pending"] == 6 and len(outbox_rows(rig.path)) == 4
    assert rig.rows.flush() is True and rig.rows.flush() is True

    assert rig.rows.view()["pending"] == 0
    assert [r["v"] for r in outbox_rows(rig.path)] == [float(i) for i in range(10)]
    assert [len(rows) for _, rows, _, _ in read_batches(rig.path)] == [4, 4, 2]


def test_value_and_ts_drops_are_counted_per_reason_and_good_rows_still_go(rig):
    rig.feed("N", "a", float("nan"))                                   # value
    rig.feed("N", "a", None, "")                                       # value (empty text)
    rig.feed("N", "a", None, "x" * (TEXT_MAX + 1))                     # value (too long)
    rig.feed("N", "a", None, "\ud800")                                 # value (lone surrogate)
    rig.feed("N", "a", 1.0, None, 0, float("nan"))                     # ts
    rig.feed("N", "a", 2.0, None, 0, True)                             # ts
    rig.feed("N", "a", 3.0)                                            # good

    assert rig.rows.flush() is True

    assert rig.rows.dropped == {"unmapped": 0, "value": 4, "ts": 2, "ram": 0}
    assert [r["v"] for r in outbox_rows(rig.path)] == [3.0]
    assert outbox_rows(rig.path)[0]["seq"] == 1                        # dropped rows burnt no seq


def test_an_unusable_arrival_clock_keeps_a_row_with_its_own_good_ts_and_drops_one_without(rig):
    # Round 3 (`clock_ok`, reviewer R2-2b): an edge clock of 1970 must not make the node's correct
    # ts the casualty (round 2 dropped both rows); only the row that NEEDS the arrival time goes.
    rig.wall = 1000.0                                                  # the EDGE clock itself is wrong
    rig.feed("N", "a", 1.0, None, 0, None)                             # needs the arrival time: drop
    rig.feed("N", "a", 2.0, None, 0, NOW)                              # carries its own good ts: kept

    assert rig.rows.flush() is True

    assert rig.rows.dropped["ts"] == 1
    assert [(r["v"], r["ts"]) for r in outbox_rows(rig.path)] == [(2.0, NOW_TEXT)]


def test_a_node_whose_prefixed_name_is_too_long_is_dropped_as_unmapped_others_go_on(rig, caplog):
    rig.feed("s" * 60, "a", 1.0)                                       # fine with an empty prefix
    settings.acm_serial_prefix = "P" * 16                              # 76 > 64 once prefixed
    rig.feed("ok1", "a", 2.0)

    assert rig.rows.flush() is True

    assert rig.rows.dropped["unmapped"] == 1
    assert [(r["node"], r["v"]) for r in outbox_rows(rig.path)] == [("P" * 16 + "ok1", 2.0)]


# ----------------------------------------------------------------------
# 5. seq through the pipeline
# ----------------------------------------------------------------------
def test_seq_is_per_node_consecutive_and_persisted_under_the_acm_key(rig):
    for i in range(3):
        rig.feed("A", "x", float(i))
    rig.feed("B", "x", 9.0)
    rig.feed("B", "x", 10.0)
    rig.rows.flush()
    rig.feed("A", "x", 3.0)
    rig.rows.flush()

    by_node = {}
    for r in outbox_rows(rig.path):
        by_node.setdefault(r["node"], []).append(r["seq"])

    assert by_node == {"A": [1, 2, 3, 4], "B": [1, 2]}
    assert stored_seq(rig.path, "A") == 4 and stored_seq(rig.path, "B") == 2


def test_seq_wraps_through_the_pipeline_and_is_never_zero(rig):
    set_seq(rig.path, "A", SEQ_MAX - 1)
    for i in range(4):
        rig.feed("A", "x", float(i))

    rig.rows.flush()

    assert [r["seq"] for r in outbox_rows(rig.path)] == [SEQ_MAX, 1, 2, 3]
    assert stored_seq(rig.path, "A") == 3


# ----------------------------------------------------------------------
# readings cap / chunking through the pipeline
# ----------------------------------------------------------------------
def test_chunk_size_is_clamped_to_the_outbox_cap_and_zero_means_unlimited(rig):
    settings.acm_outbox_max_rows = 10
    for i in range(25):
        rig.feed("N", "a", float(i))
    rig.rows.flush()

    sizes = [n for _, _, n, _ in read_batches(rig.path)]
    assert sizes == [10, 10, 5]                                        # never one batch bigger than the cap
    assert [r["v"] for r in outbox_rows(rig.path)] == [float(i) for i in range(25)]

    settings.acm_outbox_max_rows = 0
    for i in range(25):
        rig.feed("N", "a", float(i))
    rig.rows.flush()
    assert [n for _, _, n, _ in read_batches(rig.path)][-1] == 25      # one batch: no cap, < 4000


def test_the_cap_is_applied_by_flush_and_drops_the_oldest_whole_batches(rig):
    settings.acm_outbox_max_rows = 10
    for round_ in range(4):
        for i in range(6):
            rig.feed("N", "a", float(round_ * 10 + i))
        rig.rows.flush()

    stats = rig.store.acm_outbox_stats()
    assert stats["rows"] <= 12 and stats["dropped"] > 0
    assert stats["dropped"] + stats["rows"] == 24                      # conservation
    vals = [r["v"] for r in outbox_rows(rig.path)]
    assert vals == sorted(vals) and vals[-1] == 35.0                   # the newest survive
    assert Store(rig.path).acm_outbox_stats()["dropped"] == stats["dropped"]
    assert rig.rows.view()["dropped"] == stats["dropped"]


# ----------------------------------------------------------------------
# liveness through the pipeline
# ----------------------------------------------------------------------
def test_node_is_online_after_a_good_flush_and_offline_after_30_s_without_good_rows(rig):
    rig.feed("A", "x", 1.0, q=0)
    rig.rows.flush()
    assert rig.rows.liveness.snapshot() == {"A": True}
    assert rig.rows.liveness.drain_changes() == [("A", True)]

    rig.mono += NODE_OFFLINE_S - 0.1
    rig.rows.flush()
    assert rig.rows.liveness.snapshot() == {"A": True}
    rig.mono += 0.1
    rig.rows.flush()                                                   # even a flush with nothing queued ticks
    assert rig.rows.liveness.snapshot() == {"A": False}
    assert rig.rows.liveness.drain_changes() == [("A", False)]


def test_only_ok_and_sim_readings_make_a_node_online_stale_and_bad_do_not(rig):
    rig.feed("S", "x", 1.0, q=1)                                       # stale
    rig.feed("B", "x", 1.0, q=2)                                       # bad
    rig.feed("O", "x", 1.0, q=None)                                    # ok
    rig.feed("M", "x", 1.0, q=8)                                       # sim
    rig.feed("U", "x", 1.0, q=77)                                      # unknown code -> bad

    rig.rows.flush()

    assert rig.rows.liveness.snapshot() == {"O": True, "M": True}


def test_stale_or_bad_readings_do_not_refresh_the_online_window(rig):
    rig.feed("A", "x", 1.0, q=0)
    rig.rows.flush()
    rig.mono += 20
    rig.feed("A", "x", 1.0, q=1)
    rig.feed("A", "x", 1.0, q=2)
    rig.rows.flush()
    assert rig.rows.liveness.snapshot() == {"A": True}

    rig.mono += 10                                                     # 30 s since the last GOOD one
    rig.rows.flush()

    assert rig.rows.liveness.snapshot() == {"A": False}


def test_a_dropped_or_failed_batch_does_not_make_a_node_online(rig, monkeypatch):
    rig.feed("A", "x", float("nan"))                                   # dropped at build time
    rig.rows.flush()
    assert rig.rows.liveness.snapshot() == {}

    rig.feed("B", "x", 1.0)
    monkeypatch.setattr(rig.store, "acm_outbox_push", boom)
    rig.mono += 10
    assert rig.rows.flush() is False

    assert rig.rows.liveness.snapshot() == {}


# ======================================================================
# premises (a) + (b): paho threads append while the loop flushes
# ======================================================================
def test_threads_appending_during_flushes_with_failures_lose_nothing_and_keep_order(
        rig, monkeypatch):
    monkeypatch.setattr(acm_rows, "FLUSH_MAX_READINGS", 300)
    threads_n, per = 4, 1500
    names = ["T%d" % t for t in range(threads_n)]
    for name in names:
        rig.nodes.observe(name, "c")                                   # main thread observes first
    push = Push(rig, monkeypatch)
    calls = [0]

    def flaky(batches):
        calls[0] += 1
        if calls[0] % 5 == 0:
            raise sqlite3.OperationalError("disk I/O error")

    push.hook = flaky

    def worker(name):
        for i in range(per):
            rig.rows.add(name, "c", float(i), None, 0, None)

    workers = [threading.Thread(target=worker, args=(n,)) for n in names]
    for t in workers:
        t.start()
    deadline = time.monotonic() + 60
    while (any(t.is_alive() for t in workers) or rig.rows._pending) and time.monotonic() < deadline:
        rig.mono += 100
        rig.rows.flush()
    for t in workers:
        t.join(10)
    assert not rig.rows._pending, "pending readings left after the drain loop"

    per_node = {}
    for r in outbox_rows(rig.path):
        per_node.setdefault(r["node"], []).append((r["v"], r["seq"]))
    assert sorted(per_node) == names
    for name, seen in per_node.items():
        assert [v for v, _ in seen] == [float(i) for i in range(per)], name   # no loss/dup/reorder
        seqs = [s for _, s in seen]
        assert seqs == sorted(set(seqs)) and seqs[0] >= 1, name          # unique, strictly increasing
    assert rig.rows.dropped["ram"] == 0 and calls[0] >= 5                # failures really happened


# ======================================================================
# 8. AcmNodes.wire / known / blocked_serials
# ======================================================================
def seed_nodes(store):
    store.kv_set(KV_PREFIX, {"prefix": ""})
    store.acm_nodes_save(
        [("act", "act", "active", "created", 1.0, 1.0),
         ("pen", "pen", "pending", "", 0.0, 1.0),
         ("rev", "rev", "revoked", "created", 1.0, 1.0),
         ("rej", "rej", "rejected", "refused", 1.0, 1.0),
         ("odd", "odd", "banana", "", 0.0, 1.0),
         ("noacm", "", "revoked", "", 0.0, 1.0)],
        [(s, "Temp", "temp") for s in ("act", "pen", "rev", "rej", "odd", "noacm")])


@pytest.fixture
def seeded(tmp_path):
    return Rig(tmp_path, name="seeded.db", seed=seed_nodes)


def test_blocked_states_are_exactly_revoked_and_rejected():
    assert BLOCKED_STATES == frozenset(("revoked", "rejected"))


def test_wire_returns_odoo_names_for_usable_nodes_and_none_for_blocked_ones(seeded):
    nodes = seeded.nodes

    assert nodes.wire("act", "Temp") == ("act", "temp")
    assert nodes.wire("pen", "Temp") == ("pen", "temp")
    assert nodes.wire("odd", "Temp") == ("odd", "temp")                # unknown state is not blocked
    assert nodes.wire("rev", "Temp") is None
    assert nodes.wire("rej", "Temp") is None
    assert nodes.wire("noacm", "Temp") is None                         # no Odoo serial yet
    assert nodes.wire("act", "Other") is None                          # channel not mapped
    assert nodes.wire("ghost", "Temp") is None
    assert nodes.wire(None, "Temp") is None and nodes.wire("act", None) is None
    assert nodes.wire(5, 5) is None and nodes.wire(["act"], "Temp") is None


def test_known_is_a_pure_channel_map_lookup(seeded):
    nodes = seeded.nodes

    assert nodes.known("act", "Temp") is True
    assert nodes.known("rev", "Temp") is True                          # blocking happens in wire(), at flush
    assert nodes.known("act", "Other") is False
    assert nodes.known("ghost", "Temp") is False
    assert nodes.known(None, "Temp") is False and nodes.known("act", None) is False
    assert nodes.known("act", 5) is False and nodes.known(5, "Temp") is False
    assert nodes.known(["act"], "Temp") is False


def test_known_turns_true_only_after_observe_maps_the_channel(rig):
    assert rig.nodes.known("N", "a") is False
    rig.nodes.observe("N", "a")
    assert rig.nodes.known("N", "a") is True
    assert rig.nodes.known("N", "b") is False


def test_blocked_serials_are_the_odoo_serials_of_revoked_and_rejected_nodes(seeded):
    assert seeded.nodes.blocked_serials() == {"rev", "rej"}            # noacm has no serial: excluded


def test_blocked_serials_empty_when_nothing_is_blocked(rig):
    rig.nodes.observe("N", "a")
    assert rig.nodes.blocked_serials() == set()


def test_readings_of_a_revoked_or_rejected_node_are_dropped_at_flush_without_burning_seq(seeded):
    for serial in ("act", "rev", "rej", "pen"):
        seeded.rows.add(serial, "Temp", 1.0, None, 0, None)

    assert seeded.rows.flush() is True

    assert sorted(r["node"] for r in outbox_rows(seeded.path)) == ["act", "pen"]
    assert seeded.rows.dropped["unmapped"] == 2
    assert stored_seq(seeded.path, "rev") is None and stored_seq(seeded.path, "rej") is None
    assert stored_seq(seeded.path, "act") == 1


def test_drop_blocked_with_the_real_blocked_serials(seeded):
    rows = [{"node": n, "seq": i} for i, n in enumerate(["act", "rev", "rej", "pen"], 1)]

    kept, dropped = drop_blocked(rows, seeded.nodes.blocked_serials())

    assert [r["node"] for r in kept] == ["act", "pen"] and dropped == 2


# ======================================================================
# 9. EdgeAgent + /ops wiring
# ======================================================================
@pytest.fixture
def agent(tmp_path):
    settings.state_dir = tmp_path
    settings.uplink_profile = "acm"
    settings.mqtt_consumer_enabled = False
    return EdgeAgent()


async def test_profile_acm_wires_an_acm_rows_over_the_agents_store_and_nodes(agent):
    assert isinstance(agent.acm_rows, AcmRows)
    assert agent.acm_rows._store is agent.store and agent.acm_rows._nodes is agent.acm.nodes
    await agent.odoo.aclose()


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_other_profiles_have_no_acm_rows(tmp_path, profile):
    settings.state_dir = tmp_path
    settings.uplink_profile = profile
    settings.mqtt_consumer_enabled = False
    other = EdgeAgent()

    assert other.acm_rows is None
    await other.odoo.aclose()


async def test_on_value_under_acm_feeds_the_row_pipeline_and_still_writes_history(agent):
    agent._on_value("SER1", "temp", 21.5, None, 0, time.time(), True)
    agent._on_value("SER1", "temp", 22.5, None, 1, time.time(), True)

    assert agent.acm_rows.view()["pending"] == 2
    assert len(agent.store.history_recent(limit=10)) == 2               # history unchanged
    assert agent._pending == {} and agent.store.outbox_count() == 0     # no pcm path
    assert agent.acm_rows.flush() is True
    rows = outbox_rows(settings.sqlite_path)
    assert [(r["node"], r["ch"], r["v"], r["q"]) for r in rows] == [
        ("SER1", "temp", 21.5, "ok"), ("SER1", "temp", 22.5, "stale")]
    for row in rows:
        assert_wire_row(row)
    await agent.odoo.aclose()


async def test_on_value_under_acm_with_a_rejected_node_keeps_history_only(agent):
    agent._on_value("bad name!", "temp", 1.0, None, 0, time.time(), True)

    assert agent.acm_rows.view()["pending"] == 0
    assert len(agent.store.history_recent(limit=10)) == 1
    await agent.odoo.aclose()


async def test_on_value_acm_pipeline_exception_is_logged_once_and_never_escapes(
        agent, monkeypatch, caplog):
    def explode(*args, **kwargs):
        raise RuntimeError("add exploded")

    monkeypatch.setattr(agent.acm_rows, "add", explode)

    for i in range(3):
        agent._on_value("SER1", "temp", float(i), None, 0, time.time(), True)

    assert len(agent.store.history_recent(limit=10)) == 3
    errs = [r for r in records(caplog, SCHED_LOG) if "lỗi ghi nhận node" in r.getMessage()]
    assert len(errs) == 1
    await agent.odoo.aclose()


async def test_acm_flush_loop_survives_exceptions_and_logs_once_per_exception_class(
        agent, monkeypatch, caplog):
    monkeypatch.setattr(scheduler, "ACM_FLUSH_S", 0.005)
    calls = []
    script = [ValueError("a"), ValueError("b"), ValueError("c"), OSError("d"), OSError("e"), None]

    def flush():
        calls.append(1)
        item = script[len(calls) - 1] if len(calls) <= len(script) else None
        if item is not None:
            raise item
        return True

    monkeypatch.setattr(agent.acm_rows, "flush", flush)
    task = asyncio.create_task(agent._acm_flush_loop())
    deadline = time.monotonic() + 5
    while len(calls) < 10 and time.monotonic() < deadline:
        await asyncio.sleep(0.01)

    assert len(calls) >= 10 and not task.done()                         # still alive after 5 exceptions
    errs = records(caplog, SCHED_LOG)
    assert [r.exc_info[0] for r in errs if r.exc_info] == [ValueError, OSError]   # once per class
    agent._stopping.set()
    await asyncio.wait_for(task, 2)                                    # exits when stopping is set
    await agent.odoo.aclose()


async def test_acm_flush_loop_does_not_swallow_cancellation(agent, monkeypatch):
    monkeypatch.setattr(scheduler, "ACM_FLUSH_S", 0.005)
    task = asyncio.create_task(agent._acm_flush_loop())
    await asyncio.sleep(0.03)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    await agent.odoo.aclose()


async def test_start_runs_the_flush_loop_and_readings_reach_the_outbox_without_a_manual_flush(
        agent, monkeypatch):
    monkeypatch.setattr(scheduler, "ACM_FLUSH_S", 0.01)

    async def idle():
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "_gc_loop", idle)
    for obj in (agent.acm, agent.acm_config):
        monkeypatch.setattr(obj, "start", lambda: asyncio.sleep(0))
        monkeypatch.setattr(obj, "stop", lambda: asyncio.sleep(0))
    await agent.start()
    try:
        assert [t.get_coro().__name__ for t in agent._tasks] == ["idle", "_acm_flush_loop"]
        agent._on_value("SER1", "temp", 5.0, None, 0, time.time(), True)
        deadline = time.monotonic() + 5
        while agent.store.acm_outbox_stats()["rows"] < 1 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert agent.store.acm_outbox_stats()["rows"] == 1
    finally:
        await agent.stop()


async def test_stop_does_a_final_flush_of_what_is_still_in_ram(agent, monkeypatch):
    for obj in (agent.acm, agent.acm_config):
        monkeypatch.setattr(obj, "stop", lambda: asyncio.sleep(0))
    agent._on_value("SER1", "temp", 1.0, None, 0, time.time(), True)
    agent._on_value("SER1", "temp", 2.0, None, 0, time.time(), True)
    assert agent.store.acm_outbox_stats()["rows"] == 0                  # still only in RAM

    await agent.stop()

    reopened = Store(settings.sqlite_path)
    assert reopened.acm_outbox_stats()["rows"] == 2
    assert [r["v"] for r in outbox_rows(settings.sqlite_path)] == [1.0, 2.0]


async def test_stop_survives_a_failing_final_flush_and_still_shuts_everything_down(
        agent, monkeypatch, caplog):
    for obj in (agent.acm, agent.acm_config):
        monkeypatch.setattr(obj, "stop", lambda: asyncio.sleep(0))

    def explode(force=False):
        raise RuntimeError("final flush exploded")

    monkeypatch.setattr(agent.acm_rows, "flush", explode)
    agent._on_value("SER1", "temp", 1.0, None, 0, time.time(), True)    # something is left in RAM

    await agent.stop()                                                  # must not raise

    assert any("flush cuối" in r.getMessage() for r in records(caplog, SCHED_LOG))
    assert agent.odoo._client is None or agent.odoo._client.is_closed


async def test_ops_state_carries_acm_outbox_with_the_expected_keys(make_rig):
    from edge_collector.store import Store as _Store  # noqa: F401
    rig = make_rig("acm")
    await rig.enrol(PEND)
    agent = rig.agent
    agent.acm_rows = AcmRows(agent.store, rig.up.nodes)                 # same wiring as production
    agent._on_value("SER1", "temp", 1.0, None, 0, time.time(), True)
    agent._on_value("SER1", "temp", float("nan"), None, 0, time.time(), True)
    assert agent.acm_rows.flush() is True

    body = rig.client.get("/ops/api/state").json()["acm"]["outbox"]

    assert set(body) == {"batches", "rows", "bytes", "dropped", "oldest_age_s", "pending", "error",
                         "discarded"}
    assert (body["batches"], body["rows"], body["pending"], body["error"]) == (1, 1, 0, "")
    assert body["discarded"] == {"unmapped": 0, "value": 1, "ts": 0, "ram": 0}
    assert body["bytes"] > 0 and body["oldest_age_s"] >= 0


async def test_ops_state_has_no_outbox_key_without_an_acm_rows_object(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    rig.agent.acm_rows = None

    body = rig.client.get("/ops/api/state").json()["acm"]

    assert "outbox" not in body


async def test_ops_page_outbox_cards_are_drawn_with_textcontent_only(make_rig):
    body = drawacm_source()

    for label in ("Hàng đo chờ gửi", "Hàng đo đã bỏ (trần outbox)", "Hàng đo trong RAM",
                  "Lỗi ghi outbox"):
        assert label in body, label
    for field in ("a.outbox.rows", "a.outbox.dropped", "a.outbox.pending", "a.outbox.error"):
        assert field in body, field
    assert "textContent" in body
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert banned not in body, banned
