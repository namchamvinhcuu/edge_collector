# -*- coding: utf-8 -*-
"""Round-2 regression tests for plan acm-edge-upgrade step 11 (acm row pipeline), one group per
reviewer finding that main fixed after round 1:

F1  `EdgeAgent.stop()` does the final `acm_rows.flush()` AFTER `manager.shutdown()`
F2  `value_of` rejects text containing U+0000 (psycopg2 refuses NUL -> Odoo loses the row)
F3  build-time drop counters are merged only after a successful outbox push + one WARNING/reason
F4  /ops `drawAcm` card for `outbox.discarded`
F6  `chunk_rows` payload is exactly <= max_bytes
F7  `ts_text`: only None or a NUMBER outside [EPOCH_SANE_S, arrival + 1 day] is replaced by the
    arrival time; falsy non-numbers are dropped

Kept apart from tests/test_acm_rows.py (already ~1700 lines; Nam decides about splitting it). Helpers
and fixtures are imported from there. Nothing here touches the network, the real .env or var*/."""
import asyncio
import json
import logging
import time

import pytest

import edge_collector.acm_rows as acm_rows
from edge_collector.acm_rows import (
    BATCH_MAX_ROWS, EPOCH_SANE_S, FUTURE_SKEW_S, RETRY_MAX_S, TEXT_MAX, chunk_rows, make_row,
    ts_text, value_of)
from edge_collector.config import settings

from test_acm_enrol import PEND, _idle_loop, anyio_backend  # noqa: F401  (fixtures for make_rig)
from test_acm_enrol_ui import drawacm_source, make_rig  # noqa: F401  (fixture used by /ops tests)
from test_acm_rows import (  # noqa: F401  (fixtures + helpers of the round-1 file)
    NOW, NOW_TEXT, ROWS_LOG, SCHED_LOG, Push, Rig, _acm_rows_settings, agent, assert_wire_row, boom,
    make_rows, outbox_rows, records, rig, seeded)

pytestmark = pytest.mark.anyio


def warnings_of(caplog):
    return [r for r in caplog.records if r.name == ROWS_LOG and r.levelno == logging.WARNING]


# ======================================================================
# F1 - final flush AFTER manager.shutdown()
# ======================================================================
async def test_f1_readings_delivered_during_every_shutdown_await_reach_the_outbox(agent, monkeypatch):
    """Regression test for review finding F1: drivers / the MQTT consumer / the node HTTP intake keep
    calling `_on_value` while `stop()` awaits acm_config.stop / acm.stop / mqtt_consumer.stop /
    manager.shutdown; the readings they deliver there used to miss the final flush."""
    delivered = []

    def deliver(tag):
        async def stopper():
            agent._on_value("SER1", "temp", float(len(delivered)), None, 0, time.time(), True)
            delivered.append(tag)
            await asyncio.sleep(0)
        return stopper

    monkeypatch.setattr(agent.acm_config, "stop", deliver("acm_config"))
    monkeypatch.setattr(agent.acm, "stop", deliver("acm"))
    monkeypatch.setattr(agent.mqtt_consumer, "stop", deliver("mqtt"))
    monkeypatch.setattr(agent.manager, "shutdown", deliver("manager"))
    assert agent.store.acm_outbox_stats()["rows"] == 0

    await agent.stop()

    assert delivered == ["acm_config", "acm", "mqtt", "manager"]
    rows = outbox_rows(settings.sqlite_path)
    assert [r["v"] for r in rows] == [0.0, 1.0, 2.0, 3.0]             # even the LAST await's reading
    for row in rows:
        assert_wire_row(row)


async def test_f1_a_reading_delivered_only_during_manager_shutdown_is_not_lost(agent, monkeypatch):
    async def shutdown():
        await asyncio.sleep(0)
        agent._on_value("SER9", "late", 42.0, None, 0, time.time(), True)

    monkeypatch.setattr(agent.manager, "shutdown", shutdown)
    for obj in (agent.acm, agent.acm_config):
        monkeypatch.setattr(obj, "stop", lambda: asyncio.sleep(0))

    await agent.stop()

    assert [(r["node"], r["ch"], r["v"]) for r in outbox_rows(settings.sqlite_path)] == [
        ("SER9", "late", 42.0)]


async def test_f1_the_final_flush_is_the_last_acm_step_of_stop(agent, monkeypatch):
    events = []

    def note(tag):
        async def step():
            events.append(tag)
        return step

    monkeypatch.setattr(agent.acm_config, "stop", note("acm_config.stop"))
    monkeypatch.setattr(agent.acm, "stop", note("acm.stop"))
    monkeypatch.setattr(agent.mqtt_consumer, "stop", note("mqtt.stop"))
    monkeypatch.setattr(agent.manager, "shutdown", note("manager.shutdown"))
    agent._on_value("SER1", "temp", 1.0, None, 0, time.time(), True)    # a backlog, or no flush is due

    def fake_flush(force=False):
        events.append("flush(force=%s)" % force)
        agent.acm_rows._pending.clear()                                 # drained: the loop ends
        return True

    monkeypatch.setattr(agent.acm_rows, "flush", fake_flush)

    await agent.stop()

    assert events == ["acm_config.stop", "acm.stop", "mqtt.stop", "manager.shutdown",
                      "flush(force=True)"]


# ======================================================================
# F2 - NUL in text
# ======================================================================
@pytest.mark.parametrize("s", ["\x00", "a\x00", "\x00a", "ab\x00cd", "x\x00" * 50, "\x00" * TEXT_MAX,
                               "line\r\n\x00"])
def test_f2_text_containing_nul_is_a_value_drop(s):
    """Regression test for review finding F2: psycopg2 raises on a NUL, Odoo then loses the row."""
    assert value_of(None, s) == (None, "value")
    assert make_row("N", "c", None, s, 0, None, NOW) == (None, "value")


@pytest.mark.parametrize("s", ["a\r\nb", "tab\there", "\x01\x1f", "\x7f", "line\n", "\r", "\x85",
                               " ", "﻿", "\U0001F600", "x" * (TEXT_MAX - 1) + "\x01",
                               "0", " ", "NUL", "\\x00", "\\u0000"])
def test_f2_other_control_characters_and_nul_lookalikes_stay_accepted(s):
    assert value_of(None, s) == (s, None)


def test_f2_a_nul_text_is_dropped_and_counted_value_through_the_pipeline(rig, caplog):
    caplog.set_level(logging.WARNING, logger=ROWS_LOG)
    rig.feed("N", "a", None, "bad\x00text")                            # dropped: value
    rig.feed("N", "a", None, "good\r\ntext")                           # kept
    rig.feed("N", "a", 1.0)                                            # kept

    assert rig.rows.flush() is True

    rows = outbox_rows(rig.path)
    assert [(r["v"], r["seq"]) for r in rows] == [("good\r\ntext", 1), (1.0, 2)]   # no seq burnt
    assert rig.rows.dropped == {"unmapped": 0, "value": 1, "ts": 0, "ram": 0}
    stored = rig.store._cx.execute("SELECT payload FROM acm_outbox").fetchall()
    assert all("\\u0000" not in p for (p,) in stored)                  # no NUL reaches the wire
    assert len(warnings_of(caplog)) == 1


# ======================================================================
# F3 - build-time drop counters (merge after success) + one WARNING per reason
# ======================================================================
def test_f3_nothing_is_merged_into_the_counters_while_the_flush_keeps_failing(rig, monkeypatch):
    rig.feed("N", "a", float("nan"))                                   # value
    rig.feed("N", "a", 1.0, None, 0, float("nan"))                     # ts
    rig.feed("N", "a", 2.0)
    push = Push(rig, monkeypatch)
    push.hook = boom

    for _ in range(3):
        rig.mono += RETRY_MAX_S + 1
        assert rig.rows.flush() is False
        assert rig.rows.dropped == {"unmapped": 0, "value": 0, "ts": 0, "ram": 0}
        assert rig.pending_values()[1:] == [1.0, 2.0] and len(rig.pending_values()) == 3

    push.hook = None
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True

    assert rig.rows.dropped == {"unmapped": 0, "value": 1, "ts": 1, "ram": 0}   # once, not 4x
    assert [r["v"] for r in outbox_rows(rig.path)] == [2.0]


def test_f3_the_unmapped_branch_is_counted_once_after_failed_retries(seeded, monkeypatch):
    """`wire() is None` (node revoked/rejected after its readings were queued) is the second
    build-time drop site: same rule, counted only once the outbox write succeeded."""
    for serial in ("act", "rev", "rej", "pen"):
        seeded.rows.add(serial, "Temp", 1.0, None, 0, None)
    push = Push(seeded, monkeypatch)
    push.hook = boom

    for _ in range(3):
        seeded.mono += RETRY_MAX_S + 1
        assert seeded.rows.flush() is False
        assert seeded.rows.dropped["unmapped"] == 0
    assert len(seeded.rows._pending) == 4                              # all four still queued
    push.hook = None
    seeded.mono += RETRY_MAX_S + 1
    assert seeded.rows.flush() is True

    assert seeded.rows.dropped["unmapped"] == 2                        # rev + rej, once each
    assert sorted(r["node"] for r in outbox_rows(seeded.path)) == ["act", "pen"]


def test_f3_make_row_unmapped_names_also_wait_for_a_successful_push(rig, monkeypatch):
    rig.feed("s" * 60, "a", 1.0)
    settings.acm_serial_prefix = "P" * 16                              # 76 chars once prefixed
    rig.feed("ok1", "a", 2.0)
    push = Push(rig, monkeypatch)
    push.hook = boom

    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is False
    assert rig.rows.dropped["unmapped"] == 0
    push.hook = None
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True

    assert rig.rows.dropped["unmapped"] == 1


def test_f3_one_warning_per_drop_reason_then_silence_while_the_counter_keeps_counting(
        seeded, caplog):
    caplog.set_level(logging.WARNING, logger=ROWS_LOG)
    nan = float("nan")
    seeded.rows.add("act", "Temp", nan, None, 0, None)
    assert seeded.rows.flush() is True
    first = warnings_of(caplog)
    assert len(first) == 1 and "lý do value," in first[0].getMessage()

    for _ in range(3):                                                 # same reason again: silent
        seeded.rows.add("act", "Temp", nan, None, 0, None)
    assert seeded.rows.flush() is True
    assert len(warnings_of(caplog)) == 1 and seeded.rows.dropped["value"] == 4

    seeded.rows.add("act", "Temp", 1.0, None, 0, nan)                  # a NEW reason: one more
    assert seeded.rows.flush() is True
    assert len(warnings_of(caplog)) == 2
    assert "lý do ts," in warnings_of(caplog)[1].getMessage()

    seeded.rows.add("rev", "Temp", 1.0, None, 0, None)                 # revoked node: unmapped
    assert seeded.rows.flush() is True
    msgs = [r.getMessage() for r in warnings_of(caplog)]
    assert len(msgs) == 3 and "lý do unmapped," in msgs[2]

    seeded.rows.add("act", "Temp", nan, None, 0, None)
    seeded.rows.add("act", "Temp", 1.0, None, 0, nan)
    seeded.rows.add("rej", "Temp", 1.0, None, 0, None)
    assert seeded.rows.flush() is True
    assert len(warnings_of(caplog)) == 3                               # all three already logged
    assert seeded.rows.dropped == {"unmapped": 2, "value": 5, "ts": 2, "ram": 0}


def test_f3_a_failed_flush_logs_no_drop_warning_the_success_does_it_once(rig, monkeypatch, caplog):
    caplog.set_level(logging.WARNING, logger=ROWS_LOG)
    rig.feed("N", "a", float("nan"))
    rig.feed("N", "a", 1.0)
    push = Push(rig, monkeypatch)
    push.hook = boom

    for _ in range(3):
        rig.mono += RETRY_MAX_S + 1
        assert rig.rows.flush() is False
    assert warnings_of(caplog) == []                                   # nothing built, nothing logged
    push.hook = None
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True

    assert len(warnings_of(caplog)) == 1


def test_f3_a_batch_with_only_drops_still_counts_and_logs(rig, caplog):
    """No row survives: nothing is pushed, yet the discards are merged and logged."""
    caplog.set_level(logging.WARNING, logger=ROWS_LOG)
    rig.feed("N", "a", float("nan"))
    rig.feed("N", "a", None, "")

    assert rig.rows.flush() is True

    assert rig.rows.dropped["value"] == 2 and len(warnings_of(caplog)) == 1
    assert outbox_rows(rig.path) == []


# ======================================================================
# F4 - the /ops card for the discarded counters
# ======================================================================
async def test_f4_ops_page_has_a_card_for_the_discarded_counters_drawn_with_textcontent(make_rig):
    body = drawacm_source()

    assert "Hàng đo bị bỏ (tên/giá trị/ts/RAM)" in body
    assert "a.outbox.discarded" in body
    assert "(a.outbox && a.outbox.discarded)" in body                  # no crash without an outbox
    assert "Object.keys(a.outbox.discarded)" in body                   # one 'reason count' per key
    assert "k + ' ' + a.outbox.discarded[k]" in body
    assert "textContent" in body
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert banned not in body, banned


async def test_f4_the_state_json_feeds_the_card_with_every_drop_reason(make_rig):
    from edge_collector.acm_rows import DROP_REASONS, AcmRows
    rig = make_rig("acm")
    await rig.enrol(PEND)
    agent = rig.agent
    agent.acm_rows = AcmRows(agent.store, rig.up.nodes)
    agent._on_value("SER1", "temp", float("nan"), None, 0, time.time(), True)
    assert agent.acm_rows.flush() is True

    discarded = rig.client.get("/ops/api/state").json()["acm"]["outbox"]["discarded"]

    assert list(discarded) == list(DROP_REASONS) and discarded["value"] == 1


# ======================================================================
# F6 - chunk_rows: len(payload) <= max_bytes exactly
# ======================================================================
def payload_len(rows):
    return len("[" + ",".join(json.dumps(r, separators=(",", ":")) for r in rows) + "]")


def test_f6_a_payload_exactly_as_long_as_max_bytes_fits_in_one_batch():
    rows = make_rows(5, start=1)
    exact = payload_len(rows)

    one = chunk_rows(rows, max_bytes=exact)
    split = chunk_rows(rows, max_bytes=exact - 1)
    roomy = chunk_rows(rows, max_bytes=exact + 1)

    assert [(n, size) for _, n, size in one] == [(5, exact)]          # fits AT the limit
    assert [n for _, n, _ in split] == [4, 1]                          # one byte less: must split
    assert all(size <= exact - 1 for _, _, size in split)
    assert [n for _, n, _ in roomy] == [5]


def test_f6_every_limit_gives_batches_within_it_and_never_splits_early():
    rows = make_rows(12, start=95)                                     # 2- and 3-digit seq mixed
    texts = [json.dumps(r, separators=(",", ":")) for r in rows]
    smallest = min(payload_len([row]) for row in rows)                 # below it every row ships alone
    for limit in range(smallest, payload_len(rows) + 3):
        out = chunk_rows(rows, max_bytes=limit)
        start = 0
        for index, (payload, n, size) in enumerate(out):
            assert size == len(payload) and (size <= limit or n == 1), (limit, n, size)
            start += n
            if index + 1 < len(out):                                    # maximal: the next row would not fit
                assert size + 1 + len(texts[start]) > limit, (limit, index)
        assert start == len(rows)


def test_f6_the_default_budget_is_honoured_to_the_byte():
    rows = make_rows(3000, text_len=TEXT_MAX)

    out = chunk_rows(rows)

    assert len(out) > 1
    assert all(size <= 400_000 for _, _, size in out)
    assert BATCH_MAX_ROWS == 4000


# ======================================================================
# F7 - ts upper bound (arrival + 1 day), None-vs-falsy rule
# ======================================================================
def test_f7_the_skew_is_one_day():
    assert FUTURE_SKEW_S == 86400


@pytest.mark.parametrize("ts,expected", [
    (NOW + 86400, "2023-11-15 22:13:20"),                              # exactly arrival + 1 day
    (NOW + 86400.0, "2023-11-15 22:13:20"),
    (NOW + 86399.999, "2023-11-15 22:13:19"),
    (NOW + 86399, "2023-11-15 22:13:19"),
    (NOW + 1, "2023-11-14 22:13:21"),
    (NOW - 86400 * 365, "2022-11-14 22:13:20"),                        # the past is not capped
])
def test_f7_a_ts_up_to_and_including_arrival_plus_one_day_is_accepted_as_given(ts, expected):
    assert ts_text(ts, NOW) == expected


@pytest.mark.parametrize("ts", [NOW + 86401, NOW + 86400.5, NOW + 86400.001, 4102444800,
                                4102444800.0, 253402300800, 1e30, 2 ** 70, 10 ** 400, 1e300,
                                float("inf")])
def test_f7_a_number_beyond_arrival_plus_one_day_is_replaced_by_the_arrival_time(ts):
    assert ts_text(ts, NOW) == NOW_TEXT
    assert make_row("N", "c", 1.0, None, 0, ts, NOW)[0]["ts"] == NOW_TEXT   # a row, not a drop


@pytest.mark.parametrize("ts", [None, 0, 0.0, -0.0, -1, float("-inf"), -1e300, 1_599_999_999,
                                EPOCH_SANE_S - 0.5])
def test_f7_none_zero_and_below_the_sane_epoch_are_replaced_by_the_arrival_time(ts):
    assert ts_text(ts, NOW) == NOW_TEXT


@pytest.mark.parametrize("ts", [False, "", [], {}, (), b"", bytearray(), set(), 0j, "0", "1700000000",
                                True, float("nan"), object(), (1,), b"x"])
def test_f7_falsy_and_other_non_numbers_are_dropped_not_treated_as_missing(ts):
    """Regression test for review finding F7: only `ts is None` means "missing"; False / "" / [] /
    {} used to fall back to the arrival time (a row was written for rubbish)."""
    assert ts_text(ts, NOW) is None
    assert make_row("N", "c", 1.0, None, 0, ts, NOW) == (None, "ts")


@pytest.mark.parametrize("arrival", [NOW, NOW + 3600, NOW - 3600.5, 1_650_000_000.0])
def test_f7_the_bound_moves_with_the_arrival_time(arrival):
    just_in = arrival + 86400
    just_out = arrival + 86401
    arrival_text = ts_text(arrival, arrival)

    assert ts_text(just_in, arrival) == ts_text(just_in, 0.0 + just_in)      # kept as given
    assert ts_text(just_in, arrival) != arrival_text
    assert ts_text(just_out, arrival) == arrival_text                         # replaced


@pytest.mark.parametrize("arrival", [1_599_999_999.0, 5.0, 0.0, 1000.0, 253402300800.0, 1e30,
                                     float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("ts", [None, 0, float("inf"), 1e30])
def test_f7_a_substituted_arrival_time_that_is_itself_unusable_drops_the_row(ts, arrival):
    assert ts_text(ts, arrival) is None


def test_f7_the_pipeline_keeps_a_far_future_row_with_the_arrival_time_and_drops_rubbish(rig):
    rig.feed("N", "a", 1.0, None, 0, 4102444800)                       # 2100: arrival time
    rig.feed("N", "a", 2.0, None, 0, float("inf"))                     # inf: arrival time
    rig.feed("N", "a", 3.0, None, 0, NOW + 86400)                      # on the bound: as given
    rig.feed("N", "a", 4.0, None, 0, NOW + 86401)                      # one over: arrival time
    rig.feed("N", "a", 5.0, None, 0, False)                            # rubbish: dropped
    rig.feed("N", "a", 6.0, None, 0, "")                               # rubbish: dropped
    rig.feed("N", "a", 7.0, None, 0, [])                               # rubbish: dropped
    rig.feed("N", "a", 8.0, None, 0, None)                             # missing: arrival time

    assert rig.rows.flush() is True

    rows = outbox_rows(rig.path)
    assert [(r["v"], r["ts"]) for r in rows] == [
        (1.0, NOW_TEXT), (2.0, NOW_TEXT), (3.0, "2023-11-15 22:13:20"), (4.0, NOW_TEXT),
        (8.0, NOW_TEXT)]
    assert rig.rows.dropped == {"unmapped": 0, "value": 0, "ts": 3, "ram": 0}
    for row in rows:
        assert_wire_row(row)


def test_f7_an_edge_clock_that_is_behind_replaces_a_nodes_correct_ts_by_its_own_time(rig):
    """Consequence of the rule worth knowing: the arrival time is the only 'now' the edge has. An
    edge clock 1 year behind (sane but wrong) makes a node's correct ts look like the future."""
    rig.wall = NOW - 365 * 86400
    rig.feed("N", "a", 1.0, None, 0, NOW)

    assert rig.rows.flush() is True

    assert [r["ts"] for r in outbox_rows(rig.path)] == ["2022-11-14 22:13:20"]


@pytest.mark.parametrize("arrival", [None, "x", b"1", [], {}, object()])
def test_f7_a_non_numeric_arrival_clock_must_not_make_ts_text_raise(arrival):
    """The arrival time is `time.time()` (a float) in production, so this path is unreachable today;
    but a TypeError raised inside `AcmRows.flush` would be a poison pill (the batch is requeued and
    fails again every retry), and before the F7 hunk `ts_text(NOW, None)` returned a value."""
    result = ts_text(NOW, arrival)

    assert result == NOW_TEXT


def test_f7_the_arrival_clock_is_trusted_from_exactly_epoch_sane_s():
    """Boundary of `clock_ok` (round 3): an arrival time of exactly EPOCH_SANE_S already judges the
    upper bound; one second below it does not."""
    sane = float(EPOCH_SANE_S)
    assert ts_text(sane + 86400, sane) == "2020-09-14 12:26:40"         # on the bound: as given
    assert ts_text(sane + 86401, sane) == "2020-09-13 12:26:40"         # over it: the arrival time
    assert ts_text(sane + 86401, sane - 1) == "2020-09-14 12:26:41"     # clock not trusted: as given


@pytest.mark.parametrize("arrival", [10 ** 400, -10 ** 400, 2 ** 1024])
def test_f7_a_huge_int_arrival_clock_must_not_make_ts_text_raise(arrival):
    """Round 3: `math.isfinite(<huge int>)` raises OverflowError, and in `clock_ok` it runs OUTSIDE
    the `try`, so the 'a non-number / NaN / inf arrival time never raises' promise breaks for an int
    too large for a float. Unreachable with time.time() (a float), same latent class as the TypeError
    above. `math.isfinite(fallback)` is redundant in clock_ok (NaN fails `>= EPOCH_SANE_S`; +inf is
    harmless: `ts > inf + 86400` is False and a substituted +inf is dropped below)."""
    assert ts_text(NOW, arrival) == NOW_TEXT
    assert ts_text(None, arrival) is None                              # the substitute is unusable


# ======================================================================
# Round 3 - stop(): forced, repeated final flush after sleep(0); flush(force) / backlog()
# ======================================================================
async def noop():
    """A stop() stand-in that NEVER suspends (asyncio.sleep(0) would let queued callbacks run and
    hide the very thing the sleep(0) inside EdgeAgent.stop() is there for)."""
    return None


def quiet_stops(agent, monkeypatch):
    for obj, name in ((agent.acm, "stop"), (agent.acm_config, "stop"),
                      (agent.mqtt_consumer, "stop"), (agent.manager, "shutdown")):
        monkeypatch.setattr(obj, name, noop)


async def test_r21a_a_stop_inside_a_backoff_window_still_writes_the_pending_reading(
        agent, monkeypatch):
    """Regression test for review finding R2-1: the final flush used to honour the backoff gate, so a
    stop that came right after a failed flush left the reading in RAM."""
    quiet_stops(agent, monkeypatch)
    agent.acm_rows._mono = lambda: 1000.0                               # frozen: the gate stays shut
    agent._on_value("SER1", "temp", 5.0, None, 0, time.time(), True)
    real_push = agent.store.acm_outbox_push
    monkeypatch.setattr(agent.store, "acm_outbox_push", boom)
    assert agent.acm_rows.flush() is False                              # fails -> gate closes
    monkeypatch.setattr(agent.store, "acm_outbox_push", real_push)      # the disk is back
    assert agent.acm_rows.flush() is False                              # but the gate is still shut
    assert agent.acm_rows.backlog() == 1 and agent.store.acm_outbox_stats()["rows"] == 0

    await agent.stop()

    assert [r["v"] for r in outbox_rows(settings.sqlite_path)] == [5.0]
    assert agent.acm_rows.backlog() == 0 and agent.acm_rows.error == ""


@pytest.mark.parametrize("n,rounds,left", [(3, 1, 0), (4, 2, 0), (12, 4, 0), (15, 5, 0),
                                           (16, 5, 1), (30, 5, 15)])
async def test_r21b_a_backlog_beyond_one_flush_is_drained_in_at_most_five_rounds(
        agent, monkeypatch, n, rounds, left):
    monkeypatch.setattr(acm_rows, "FLUSH_MAX_READINGS", 3)              # one flush takes 3 readings
    quiet_stops(agent, monkeypatch)
    real_flush, calls = agent.acm_rows.flush, []

    def counting(force=False):
        calls.append(force)
        return real_flush(force=force)

    monkeypatch.setattr(agent.acm_rows, "flush", counting)
    for i in range(n):
        agent._on_value("SER1", "temp", float(i), None, 0, time.time(), True)
    assert agent.acm_rows.backlog() == n

    await agent.stop()                                                  # bounded: never loops forever

    assert calls == [True] * rounds                                     # all forced, never more than 5
    assert [r["v"] for r in outbox_rows(settings.sqlite_path)] == [float(i) for i in range(n - left)]
    assert agent.acm_rows.backlog() == left                             # the rest stays in RAM, in order
    assert [item[2] for item in agent.acm_rows._pending] == [float(i) for i in range(n - left, n)]


@pytest.mark.parametrize("how", ["call_soon", "call_soon_threadsafe"])
async def test_r21c_a_callback_queued_before_stop_reaches_the_outbox_thanks_to_sleep_zero(
        agent, monkeypatch, how):
    """paho delivers through `loop.call_soon_threadsafe`: a callback queued but not yet run when the
    last await of stop() returns used to run AFTER the final flush."""
    import threading
    quiet_stops(agent, monkeypatch)
    loop = asyncio.get_running_loop()
    args = (agent._on_value, "SER1", "temp", 9.0, None, 0, time.time(), True)
    if how == "call_soon":
        loop.call_soon(*args)
    else:
        t = threading.Thread(target=loop.call_soon_threadsafe, args=args)
        t.start()
        t.join()
    assert agent.acm_rows.backlog() == 0                                # queued, not yet delivered

    await agent.stop()

    assert [r["v"] for r in outbox_rows(settings.sqlite_path)] == [9.0]


async def test_r21_stop_stops_after_the_first_forced_flush_that_fails(agent, monkeypatch):
    quiet_stops(agent, monkeypatch)
    calls = []

    def stuck(force=False):
        calls.append(force)
        return False                                                    # backlog remains, flush stuck

    monkeypatch.setattr(agent.acm_rows, "flush", stuck)
    agent._on_value("SER1", "temp", 1.0, None, 0, time.time(), True)

    await agent.stop()

    assert calls == [True]                                              # one attempt, no spinning


async def test_r21_stop_does_not_flush_at_all_when_nothing_is_in_ram(agent, monkeypatch):
    quiet_stops(agent, monkeypatch)
    calls = []
    monkeypatch.setattr(agent.acm_rows, "flush", lambda force=False: calls.append(force) or True)

    await agent.stop()

    assert calls == []


def test_force_attempts_through_a_closed_gate_and_a_forced_failure_sets_the_backoff_as_usual(
        rig, monkeypatch):
    rig.feed("N", "a", 1.0)
    push = Push(rig, monkeypatch)
    push.hook = boom

    assert rig.rows.flush() is False                                    # fail #1 at mono 1000
    assert len(push.calls) == 1
    assert rig.rows.flush() is False and len(push.calls) == 1           # gated: no attempt
    assert rig.rows.flush(force=True) is False and len(push.calls) == 2  # forced: attempts anyway
    rig.mono += 1.5                                                     # 1001.5: fail #2 -> delay 2 s
    assert rig.rows.flush() is False and len(push.calls) == 2           # the forced failure counted
    rig.mono += 0.6                                                     # 1002.1: gate open
    push.hook = None
    assert rig.rows.flush() is True and len(push.calls) == 3

    assert [r["v"] for r in outbox_rows(rig.path)] == [1.0]
    assert rig.rows.error == "" and rig.rows.backlog() == 0


def test_a_forced_success_clears_the_error_and_reopens_the_gate(rig, monkeypatch):
    rig.feed("N", "a", 1.0)
    push = Push(rig, monkeypatch)
    push.hook = boom
    assert rig.rows.flush() is False and rig.rows.error == "cannot write acm outbox"
    push.hook = None

    assert rig.rows.flush(force=True) is True

    assert rig.rows.error == ""
    rig.feed("N", "a", 2.0)
    assert rig.rows.flush() is True                                     # gate open without waiting
    assert [r["v"] for r in outbox_rows(rig.path)] == [1.0, 2.0]


def test_force_false_is_the_default_and_keeps_honouring_the_gate(rig, monkeypatch):
    rig.feed("N", "a", 1.0)
    push = Push(rig, monkeypatch)
    push.hook = boom
    assert rig.rows.flush() is False
    push.hook = None

    assert rig.rows.flush() is False and rig.rows.flush(force=False) is False
    assert len(push.calls) == 1 and rig.rows.backlog() == 1


def test_backlog_counts_the_readings_still_in_ram(rig, monkeypatch):
    assert rig.rows.backlog() == 0
    for i in range(3):
        rig.feed("N", "a", float(i))
    rig.rows.add("never-observed", "c", 1.0, None, 0, None)             # refused by known(): not counted
    assert rig.rows.backlog() == 3

    push = Push(rig, monkeypatch)
    push.hook = boom
    assert rig.rows.flush() is False
    assert rig.rows.backlog() == 3                                      # requeued, not lost

    push.hook = None
    rig.mono += RETRY_MAX_S + 1
    assert rig.rows.flush() is True
    assert rig.rows.backlog() == 0


# ======================================================================
# Round 4 - R3-T1: the ARRIVAL time (taken in add()) is the fallback / "now" of ts_text
# ======================================================================
def test_ts_fallback_is_the_arrival_time_even_when_the_flush_comes_an_hour_later(tmp_path):
    """Regression test for review finding R3-T1: a reading without a ts of its own (drivers pass
    ts=None) is stamped with the time it ARRIVED in `AcmRows.add()`, not with the flush time (an
    outbox outage / backoff / stop-time force flush can delay the flush for a long time)."""
    rig = Rig(tmp_path)
    rig.feed("N", "a", 1.0, None, 0, None)                  # arrives at NOW, no ts of its own
    rig.wall = NOW + 3600                                   # the outbox was stuck for an hour

    assert rig.rows.flush() is True

    assert [r["ts"] for r in outbox_rows(rig.path)] == [NOW_TEXT]


def test_future_bound_is_judged_against_the_arrival_time_not_the_flush_time(tmp_path):
    """Regression test for review finding R3-T1: `ts > arrival + 1 day` is replaced by the arrival
    time; judged at flush time this 30-minutes-too-far ts (against arrival) would be kept as given."""
    rig = Rig(tmp_path)
    rig.feed("N", "a", 1.0, None, 0, NOW + 86400 + 1800)    # 30 min beyond arrival + 1 day
    rig.wall = NOW + 3600

    assert rig.rows.flush() is True

    assert [r["ts"] for r in outbox_rows(rig.path)] == [NOW_TEXT]


# ======================================================================
# Round 4 - R3-S1: stop() flushes the RAM readings from `finally`, even when a stop await raises
# ======================================================================
class StopBoom(RuntimeError):
    pass


async def raising():
    raise StopBoom("stop failed half way")


@pytest.mark.parametrize("target", ["acm_config.stop", "acm.stop", "mqtt_consumer.stop",
                                    "manager.shutdown"])
async def test_r3s1_a_stop_await_that_raises_still_flushes_the_ram_readings_before_it_propagates(
        agent, monkeypatch, target):
    """Regression test for review finding R3-S1: the four stop awaits run inside `try:` and the final
    acm flush in `finally:`; an exception from any of them used to skip the flush and lose the
    readings still in RAM. The exception still propagates and `odoo.aclose()` is still skipped."""
    quiet_stops(agent, monkeypatch)
    attr, name = target.split(".")
    monkeypatch.setattr(getattr(agent, attr), name, raising)
    closed = []
    real_aclose = agent.odoo.aclose

    async def aclose():
        closed.append(True)

    monkeypatch.setattr(agent.odoo, "aclose", aclose)
    agent._on_value("SER1", "temp", 7.0, None, 0, time.time(), True)
    assert agent.acm_rows.backlog() == 1 and agent.store.acm_outbox_stats()["rows"] == 0

    try:
        with pytest.raises(StopBoom):
            await agent.stop()

        assert [r["v"] for r in outbox_rows(settings.sqlite_path)] == [7.0]
        assert agent.acm_rows.backlog() == 0
        assert closed == []                                             # skipped, as before
    finally:
        await real_aclose()
