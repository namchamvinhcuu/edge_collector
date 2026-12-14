# -*- coding: utf-8 -*-
"""Step 12b, drain tests part 3 (split off test_acm_drain.py, which holds the shared fakes `Env` /
`DHub` and sections A-F): failures (G) and the run() loop (H).

  G  failures: publish statuses, store read/delete errors, an unserialisable stored batch
  H  the run() loop: wake-ups, survival, cancellation"""
import asyncio
import json
import logging
import sqlite3
import threading
import types

import pytest

import edge_collector.acm_drain as acm_drain
from edge_collector.acm_drain import AcmDrain
from edge_collector.acm_hub import BUSY, ERROR, FULL, OFFLINE

from test_acm_drain import (  # noqa: F401  (shared fakes and fixtures)
    DHub, Env, T0, anyio_backend, batch_of, env, error_logs, row, small, tiny, until)

pytestmark = pytest.mark.anyio


# ======================================================================
# G. failures
# ======================================================================
@pytest.mark.parametrize("status", [OFFLINE, FULL, BUSY, ERROR])
async def test_a_refused_publish_records_no_flight_and_is_retried_on_the_next_tick(env, status):
    env.push(small(3))
    env.hub.script.extend([status, status])

    await env.step()
    assert env.view()["inflight_rows"] == 0 and env.hub.published == [] and env.hub.attempts == 1
    await env.step(dt=1.0)
    assert env.hub.attempts == 2 and env.hub.published == []
    await env.step(dt=1.0)                                    # the script is empty: SENT now

    assert env.hub.attempts == 3 and len(env.hub.published) == 1
    assert env.view()["inflight_rows"] == 3 and len(env.ids()) == 1
    env.ack()
    await env.step()
    assert env.stored() == []


async def test_an_ack_for_the_mid_a_busy_hub_reports_deletes_nothing(env):
    env.push(small(3))
    env.hub.script.append(BUSY)                                # BUSY answers with the OTHER rec's mid
    await env.step()

    env.drain.acked(100)
    await env.step()

    assert len(env.ids()) == 1 and env.view()["sent_rows"] == 0


async def test_a_hub_that_is_not_connected_does_not_cost_a_store_read(env):
    env.push(small(3))
    env.hub.connected = False

    await env.step(5, dt=1.0)
    env.current = None
    await env.step(5, dt=1.0)

    assert env.calls["acm_outbox_oldest"] == [] and env.hub.attempts == 0


async def test_a_hub_that_drops_while_the_outbox_is_read_publishes_nothing_and_records_no_flight(env):
    env.push(small(3))
    real = env.store.acm_outbox_oldest

    def drops_while_reading(*args):
        out = real(*args)
        env.hub.connected = False
        return out

    env.store.acm_outbox_oldest = drops_while_reading
    await env.step()

    assert env.hub.attempts == 0 and env.view()["inflight_rows"] == 0
    env.hub.connected = True
    env.store.acm_outbox_oldest = real
    await env.step()
    assert len(env.hub.published) == 1


async def test_a_hub_replaced_while_the_outbox_is_read_publishes_on_the_new_one(env):
    env.push(small(3))
    new = DHub(env.clock, first_mid=300)
    real = env.store.acm_outbox_oldest

    def swaps_while_reading(*args):
        out = real(*args)
        env.current = new
        return out

    env.store.acm_outbox_oldest = swaps_while_reading
    await env.step()

    assert env.hub.attempts == 0 and len(new.published) == 1 and new.published[0].mid == 300


async def test_a_store_read_error_sets_error_waits_5_s_and_logs_one_traceback_per_class(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    env.push(small(3))
    env.fail["acm_outbox_oldest"].extend([sqlite3.OperationalError("disk I/O error"),
                                          sqlite3.OperationalError("disk I/O error again"),
                                          OSError("other class")])

    await env.step()
    assert env.view()["error"] == "read: OperationalError" and env.hub.attempts == 0
    assert len(env.calls["acm_outbox_oldest"]) == 1

    await env.step(dt=4.75)                                   # inside RETRY_S: the store is not touched
    assert len(env.calls["acm_outbox_oldest"]) == 1

    await env.step(dt=0.25)                                   # 5.0 s: retried (fails again, same class)
    assert len(env.calls["acm_outbox_oldest"]) == 2
    assert len(error_logs(caplog)) == 1 and error_logs(caplog)[0].exc_info[0] is sqlite3.OperationalError

    await env.step(dt=5.0)                                    # another class: its own traceback
    assert env.view()["error"] == "read: OSError" and len(error_logs(caplog)) == 2
    assert "again" not in "".join(r.getMessage() for r in error_logs(caplog))

    await env.step(dt=5.0)                                    # the store works again
    assert len(env.hub.published) == 1 and env.stored()


async def test_a_delete_error_keeps_the_acked_rows_retries_after_5_s_and_never_republishes(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    env.fail["acm_outbox_delete"].extend([sqlite3.OperationalError("locked"),
                                          sqlite3.OperationalError("locked")])
    env.ack()

    await env.step()
    assert env.view()["error"] == "delete: OperationalError"
    assert len(env.ids()) == 2 and env.view()["sent_rows"] == 0
    assert len(env.calls["acm_outbox_delete"]) == 1

    await env.step(8, dt=0.5)                                 # 4 s: no retry, no new publish
    assert len(env.calls["acm_outbox_delete"]) == 1 and env.hub.attempts == 1

    await env.step(dt=1.0)                                    # 5 s: the retry fails again
    assert len(env.calls["acm_outbox_delete"]) == 2 and len(error_logs(caplog)) == 1
    assert env.hub.attempts == 1 and len(env.ids()) == 2

    await env.step(dt=5.0)                                    # third try works
    assert len(env.calls["acm_outbox_delete"]) == 3
    assert len(env.ids()) == 1 and env.view()["sent_rows"] == 4000
    assert env.view()["error"] == ""
    assert len(env.hub.published) == 2                         # and the next batch went out


async def test_a_failed_delete_of_an_all_blocked_batch_counts_nothing_until_it_works(env):
    env.push(batch_of([row("BAD", 0), row("BAD", 1)]), small(3, tag=3))
    env.nodes.blocked = {"BAD"}
    env.fail["acm_outbox_delete"].append(OSError("full"))

    await env.step()                                           # merged: BAD rows dropped, goods sent
    env.ack()
    await env.step()                                           # the delete on the ack fails
    assert env.view()["filtered_rows"] == 0 and len(env.ids()) == 2

    await env.step(dt=5.0)
    assert env.stored() == [] and env.view()["filtered_rows"] == 2 and env.view()["sent_rows"] == 3


async def test_a_failed_delete_of_an_all_blocked_batch_alone_is_retried_not_counted_twice(env):
    env.push(batch_of([row("BAD", i) for i in range(4000)]))
    env.nodes.blocked = {"BAD"}
    env.fail["acm_outbox_delete"].append(OSError("full"))

    await env.step()
    assert env.view()["filtered_rows"] == 0 and len(env.ids()) == 1 and env.hub.attempts == 0

    await env.step(dt=4.75)                                    # RETRY_S gate (error already set)
    assert len(env.calls["acm_outbox_delete"]) == 1
    await env.step(dt=0.25)

    assert env.stored() == [] and env.view()["filtered_rows"] == 4000
    assert len(env.calls["acm_outbox_delete"]) == 2


@pytest.mark.parametrize("literal", ["NaN", "Infinity", "-Infinity"])
async def test_an_unserialisable_stored_batch_is_dropped_and_counted_not_left_to_block_the_queue(
        env, caplog, literal):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    bad_id = env.put_raw("[]", n_rows=2)
    env.replace_payload(bad_id, '[{"node":"N1","v":%s},{"node":"N1","v":1}]' % literal)
    env.nodes.blocked = set()

    await env.step()                                           # the bad one alone: dropped
    assert env.hub.attempts == 0 and env.stored() == []
    assert env.view()["unsendable_rows"] == 2 and env.view()["error"] == "encode: ValueError"
    assert env.view()["filtered_rows"] == 0                    # NOT counted as a blocked-node filter
    assert len(error_logs(caplog)) == 2                        # the traceback + "bỏ 1 lô" message

    env.push(small(3, tag=4))                                  # the queue is not blocked
    await env.step(dt=5.0)
    assert len(env.hub.published) == 1 and len(env.hub.rows()) == 3


def bad_batch(env, n_rows=2, literal="NaN"):
    """An outbox batch that decodes (json.loads accepts NaN) but can never be sent again."""
    row_id = env.put_raw("[]", n_rows=n_rows)
    env.replace_payload(row_id, "[" + ",".join('{"node":"N1","v":%s}' % literal
                                               for _ in range(n_rows)) + "]")
    return row_id


@pytest.mark.parametrize("position", [0, 1, 2], ids=["bad-first", "bad-middle", "bad-last"])
async def test_an_unencodable_batch_drops_only_itself_and_its_good_neighbours_are_sent_next(
        env, position):
    good1, good2 = small(5, tag=1), small(7, tag=2)
    pushed = []
    order = [good1, good2]
    order.insert(position, None)                              # None = the bad batch
    for item in order:
        pushed.append(bad_batch(env, 2) if item is None else env.push(item)[-1])
    bad_id = pushed[position]
    good_ids = [i for i in pushed if i != bad_id]
    stored_before = {r[0]: r for r in env.stored()}

    await env.step()

    assert env.ids() == good_ids and env.hub.attempts == 0     # ONLY the bad one is gone
    assert env.view()["unsendable_rows"] == 2 and env.view()["filtered_rows"] == 0
    assert env.view()["error"] == "encode: ValueError"
    assert {r[0]: r for r in env.stored()} == {i: stored_before[i] for i in good_ids}   # untouched

    await env.step(dt=4.75)                                    # still inside RETRY_S
    assert env.hub.attempts == 0
    await env.step(dt=0.25)                                    # the good rows go out, merged, in order
    assert len(env.hub.published) == 1
    assert env.hub.rows() == json.loads(good1[0]) + json.loads(good2[0])
    assert env.view()["error"] == "encode: ValueError"         # a read does not clear a non-read error

    env.ack()
    await env.step()
    assert env.stored() == [] and env.view()["sent_rows"] == 12
    assert env.view()["unsendable_rows"] == 2 and env.view()["filtered_rows"] == 0
    assert env.view()["error"] == ""


async def test_all_unencodable_batches_are_dropped_and_counted_and_nothing_is_published(env):
    bad_batch(env, 2)
    bad_batch(env, 3, literal="Infinity")

    await env.step()

    assert env.stored() == [] and env.hub.attempts == 0
    assert env.view()["unsendable_rows"] == 5 and env.view()["filtered_rows"] == 0
    await env.step(5, dt=5.0)
    assert env.hub.attempts == 0 and env.view()["unsendable_rows"] == 5


async def test_an_encode_error_that_no_single_batch_explains_deletes_nothing_and_is_retried(
        env, monkeypatch):
    env.push(small(3, tag=1), small(4, tag=2))
    real = json.dumps
    calls = []

    def flaky(obj, *args, **kwargs):
        calls.append(1)
        if len(calls) == 1:                                    # only the merged encode fails
            raise ValueError("odd")
        return real(obj, *args, **kwargs)

    monkeypatch.setattr(acm_drain, "json", types.SimpleNamespace(dumps=flaky))
    before = env.stored()

    await env.step()

    assert env.stored() == before and env.calls["acm_outbox_delete"] == []
    assert env.view()["error"] == "encode: ValueError" and env.view()["unsendable_rows"] == 0
    assert env.hub.attempts == 0

    await env.step(dt=5.0)                                     # retried: now it encodes
    assert len(env.hub.published) == 1 and len(env.hub.rows()) == 7


async def test_a_successful_ack_resets_the_next_force_time_so_the_next_flight_is_forced_at_15(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    await env.step(61, dt=1.0)                                 # forced at 15, 30, 60: next_force_at = +120
    assert [t - T0 for t in env.hub.reconnect_calls] == [15.0, 30.0, 60.0]

    env.ack()
    await env.step()                                           # delete + the second flight, at +61
    published_at = env.clock.t
    assert len(env.hub.published) == 2
    env.hub.reconnect_calls.clear()
    env.clock.advance(1.0)
    env.hub.reconnect()                                        # the hub reconnected (epoch + 1)
    await env.step()
    restarted = env.clock.t

    env.clock.t = restarted + 14.75
    await env.step()
    assert env.hub.reconnect_calls == []
    env.clock.t = restarted + 15.0
    await env.step()
    assert env.hub.reconnect_calls == [restarted + 15.0]       # not held back until +120
    assert restarted == published_at + 1.0


async def test_a_read_error_is_cleared_by_the_next_successful_read_even_with_an_empty_outbox(env):
    env.fail["acm_outbox_oldest"].append(sqlite3.OperationalError("x"))

    await env.step()
    assert env.view()["error"] == "read: OperationalError"
    await env.step(dt=4.75)
    assert env.view()["error"] == "read: OperationalError"     # RETRY_S gate: not read yet
    await env.step(dt=0.25)

    assert env.view()["error"] == "" and len(env.calls["acm_outbox_oldest"]) == 2
    assert env.hub.attempts == 0


async def test_only_a_read_error_is_cleared_by_a_read_a_delete_error_waits_for_its_delete(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    env.fail["acm_outbox_delete"].append(OSError("full"))
    env.ack()
    await env.step()
    assert env.view()["error"] == "delete: OSError"

    await env.step(dt=5.0)                                     # the delete works, then a read + publish

    assert env.view()["error"] == "" and len(env.hub.published) == 2


async def test_a_corrupt_json_batch_is_dropped_by_the_store_and_the_next_one_goes_out(env):
    env.put_raw("{not json", n_rows=4)
    env.push(small(3, tag=7))

    await env.step()

    assert len(env.hub.published) == 1 and len(env.hub.rows()) == 3
    assert env.store.acm_outbox_stats()["dropped"] == 4


async def test_an_exception_out_of_publish_is_not_fatal_and_is_retried_after_5_s(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    env.push(small(3))
    env.hub.exc = RuntimeError("boom")
    stopping = asyncio.Event()

    task = asyncio.create_task(env.drain.run(stopping))
    await until(lambda: env.hub.attempts >= 1, what="the first publish attempt")
    await until(lambda: env.view()["error"] == "internal: RuntimeError", what="the error")
    await asyncio.sleep(0.1)

    assert env.hub.attempts == 1                               # 5 s gate: not retried every tick
    assert not task.done()
    env.hub.exc = None
    env.clock.advance(5.0)
    await until(lambda: len(env.hub.published) == 1, what="the retry")

    stopping.set()
    env.drain.kick()
    await asyncio.wait_for(task, 2)
    assert len(error_logs(caplog)) == 1 and error_logs(caplog)[0].exc_info[0] is RuntimeError


# ======================================================================
# H. the run() loop
# ======================================================================
async def test_the_loop_publishes_wakes_on_the_own_ack_and_stops_with_the_event(env, monkeypatch):
    monkeypatch.setattr(acm_drain, "TICK_S", 30.0)           # only a wake-up can make it move
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    stopping = asyncio.Event()
    task = asyncio.create_task(env.drain.run(stopping))

    await until(lambda: len(env.hub.published) == 1, what="the first message")
    env.drain.acked(env.hub.published[0].mid + 50)           # somebody else's PUBACK: no wake-up
    await asyncio.sleep(0.15)
    assert len(env.hub.published) == 1 and len(env.ids()) == 2

    env.drain.acked(env.hub.published[0].mid)                # its own: woken at once
    await until(lambda: len(env.hub.published) == 2, timeout=2.0, what="the second message")
    assert len(env.ids()) == 1

    stopping.set()
    env.drain.kick()
    await asyncio.wait_for(task, 2)
    assert task.done() and not task.cancelled() and task.exception() is None


async def test_a_kick_wakes_the_loop_at_once(env, monkeypatch):
    monkeypatch.setattr(acm_drain, "TICK_S", 30.0)
    env.push(small(3))
    env.hub.connected = False
    stopping = asyncio.Event()
    task = asyncio.create_task(env.drain.run(stopping))
    await asyncio.sleep(0.1)
    assert env.hub.attempts == 0

    env.hub.connected = True
    env.drain.kick()                                         # what the hub's on_connect does
    await until(lambda: len(env.hub.published) == 1, timeout=2.0, what="the message after the kick")

    stopping.set()
    env.drain.kick()
    await asyncio.wait_for(task, 2)


async def test_a_kick_that_arrives_while_a_step_runs_is_not_lost(env, monkeypatch):
    monkeypatch.setattr(acm_drain, "TICK_S", 30.0)
    seen, holder = [], []

    def hub_fn():
        seen.append(1)
        if len(seen) == 1:
            holder[0].kick()                                 # a kick DURING the first step
        return env.hub

    drain = AcmDrain(env.store, env.nodes, hub_fn, clock=env.clock)
    holder.append(drain)
    stopping = asyncio.Event()
    task = asyncio.create_task(drain.run(stopping))

    await until(lambda: len(seen) >= 2, timeout=2.0, what="a second step without waiting 30 s")

    stopping.set()
    drain.kick()
    await asyncio.wait_for(task, 2)


async def test_the_loop_survives_a_step_that_raises_and_logs_one_traceback_per_class(
        env, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    monkeypatch.setattr(acm_drain, "TICK_S", 0.01)
    env.nodes.exc = RuntimeError("nodes broken")
    env.push(small(3))
    stopping = asyncio.Event()
    task = asyncio.create_task(env.drain.run(stopping))

    await until(lambda: env.view()["error"] == "internal: RuntimeError", what="the internal error")
    for _ in range(3):
        env.clock.advance(5.0)
        await asyncio.sleep(0.05)
    assert not task.done()
    assert len(error_logs(caplog)) == 1                      # one traceback for (internal, RuntimeError)

    env.nodes.exc = None
    env.clock.advance(5.0)
    await until(lambda: len(env.hub.published) == 1, what="recovery")

    stopping.set()
    await asyncio.wait_for(task, 2)


async def test_cancelling_the_loop_raises_cancelled_error_and_logs_nothing(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    stopping = asyncio.Event()
    task = asyncio.create_task(env.drain.run(stopping))
    await asyncio.sleep(0.05)

    task.cancel()
    done, _ = await asyncio.wait({task}, timeout=2.0)        # bounded: a loop that swallows it stays up
    stopping.set()                                            # (only so such a loop can still end)
    env.drain.kick()

    assert done == {task} and task.cancelled()
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert env.view()["error"] == ""


async def test_cancelling_the_loop_in_the_middle_of_a_step_ends_the_task_too(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    entered, release = threading.Event(), threading.Event()
    real = env.store.acm_outbox_oldest

    def blocked_read(*args):
        entered.set()
        release.wait(5.0)
        return real(*args)

    env.store.acm_outbox_oldest = blocked_read
    env.push(small(3))
    stopping = asyncio.Event()
    task = asyncio.create_task(env.drain.run(stopping))
    await until(entered.is_set, what="the step to be inside the store read")

    task.cancel()
    done, _ = await asyncio.wait({task}, timeout=2.0)
    release.set()                                             # free the worker thread either way
    stopping.set()
    env.drain.kick()

    assert done == {task} and task.cancelled()                # not swallowed as an "internal" error
    await asyncio.sleep(0.05)
    assert env.hub.attempts == 0 and env.view()["error"] == ""
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def test_the_loop_sleeps_between_ticks_and_one_kick_costs_exactly_one_step(env, monkeypatch):
    monkeypatch.setattr(acm_drain, "TICK_S", 30.0)
    seen = []
    stopping = asyncio.Event()

    def hub_fn():
        seen.append(1)
        if len(seen) > 50:
            stopping.set()           # a loop that spins would starve this test: end it by assertion
        return env.hub

    drain = AcmDrain(env.store, env.nodes, hub_fn, clock=env.clock)
    task = asyncio.create_task(drain.run(stopping))
    await until(lambda: len(seen) == 1, what="the first step")
    await asyncio.sleep(0.2)
    assert len(seen) == 1                                     # it waits for the tick (no spinning)

    drain.kick()
    await until(lambda: len(seen) == 2, what="the step after the kick")
    await asyncio.sleep(0.2)
    assert len(seen) == 2                                     # the wake-up was consumed

    stopping.set()
    drain.kick()
    await asyncio.wait_for(task, 2)


async def test_a_stopping_event_that_is_already_set_ends_the_loop_without_a_step(env):
    env.push(small(3))
    stopping = asyncio.Event()
    stopping.set()

    await asyncio.wait_for(env.drain.run(stopping), 2)

    assert env.hub.attempts == 0 and env.calls["acm_outbox_oldest"] == []
