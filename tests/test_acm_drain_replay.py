# -*- coding: utf-8 -*-
"""Tests of the acm replay window (plan acm-edge-upgrade, step 16a): `AcmDrain(replay_window_fn=)`
in edge_collector/acm_drain.py and the counts-only `acm` block of the public /healthz.

A hub PUBACK does not mean Odoo wrote the rows (the hub queues in RAM), so with a window > 0 the
payloads PUBACKed during the last N seconds are kept in RAM and sent once more after every hub
reconnect. The replay never touches the SQLite outbox, never counts into `sent_rows`, and goes out
BEFORE new outbox batches. Default OFF (0): behaviour must stay byte-identical (the other drain test
files are the oracle for that; here a few cases pin it again).

The fakes (`Env`, `DHub`, batch helpers) come from test_acm_drain.py: a REAL sqlite `Store`, a scripted
hub, a manual clock - no sleeping, no network.

  R1  off by default / kill switch            R5  replay never touches the outbox, goes first
  R2  replay after a reconnect, window, cap    R6  blocked nodes, failed publish, one flight at a time
  R3  first connect / hub identity             R7  AcmUplink wiring (hot window from settings)
  R4  no PUBACK of a replay -> forced reconnect  R8  /healthz acm block is counts only
"""
import json
import logging
import sqlite3
import time
import types

import pytest

import edge_collector.acm_drain as acm_drain
import edge_collector.acm_uplink as acm_uplink
from edge_collector.acm_drain import AcmDrain, ack_timeout
from edge_collector.acm_hub import BUSY, DUP, ERROR, FULL, OFFLINE
from edge_collector.config import settings

from test_acm_drain import (  # noqa: F401  (shared fakes; the fixtures are re-imported)
    CODE, REC_T, DHub, Env, anyio_backend, batch_of, fat, row, small)
from test_acm_drain import env as plain_env  # noqa: F401
from test_acm_drain_r2 import boot_active, idle_drain  # noqa: F401
from test_acm_enrol import (  # noqa: F401,F811  (autouse fixtures: URL + fake identity, idle enrol loop)
    ACT, KEY, KEY_SHA, PEND, _env, _idle_loop, anyio_backend)
from test_acm_enrol_ui import make_rig  # noqa: F401
from test_acm_hub_link import _idle_hub_run, world  # noqa: F401

pytestmark = pytest.mark.anyio

WINDOW = 120


class REnv(Env):
    """`Env` whose drain has a replay window the test can change at runtime (`self.window`)."""

    def __init__(self, tmp_path, window=WINDOW):
        super().__init__(tmp_path)
        self.window = window
        self.drain = AcmDrain(self.store, self.nodes, lambda: self.current, clock=self.clock,
                              replay_window_fn=lambda: self.window)

    def ack_last(self):
        self.drain.acked(self.current.published[-1].mid)

    @property
    def payloads(self):
        return [p.payload for p in self.hub.published]


@pytest.fixture
def renv(tmp_path):
    return REnv(tmp_path)


def pay(batch):
    return batch[0].encode("utf-8")


async def deliver(env, batch):
    """Push ONE batch, publish it, PUBACK it and let the drain delete it (a normal flight)."""
    env.push(batch)
    await env.step()
    env.ack_last()
    await env.step()
    return pay(batch)


async def replay_acked(env):
    """PUBACK the in-flight replay and let the drain book it."""
    env.ack_last()
    await env.step()


# ======================================================================
# R1. off by default / kill switch
# ======================================================================
async def test_the_default_drain_has_no_window_and_buffers_and_replays_nothing(plain_env):
    env = plain_env
    env.push(small(3, tag=1))
    await env.step()
    env.ack()
    await env.step()
    published = len(env.hub.published)
    env.hub.reconnect()
    await env.step(3)

    assert published == 1 and len(env.hub.published) == 1 and env.hub.attempts == 1
    assert env.view()["replay_buffer_bytes"] == 0
    assert (env.view()["replayed_rows"], env.view()["replayed_batches"]) == (0, 0)
    assert env.view()["sent_rows"] == 3 and env.view()["sent_batches"] == 1


@pytest.mark.parametrize("window", [0, 0.0, -5, -0.1, None, "60", "", True, False, [], float("nan")],
                         ids=repr)
async def test_a_window_that_is_not_a_positive_number_is_off(renv, window):
    renv.window = window

    await deliver(renv, small(3, tag=1))
    renv.hub.reconnect()
    await renv.step(3)

    assert len(renv.hub.published) == 1 and renv.hub.attempts == 1
    assert renv.view()["replay_buffer_bytes"] == 0 and renv.view()["replayed_rows"] == 0


async def test_the_window_function_is_read_on_every_use_not_once(renv):
    calls = []
    renv.drain._window_fn = lambda: calls.append(1) or WINDOW

    await deliver(renv, small(3, tag=1))
    first = len(calls)
    renv.hub.reconnect()
    await renv.step()

    assert first >= 1 and len(calls) > first


async def test_turning_the_window_off_at_runtime_clears_the_buffer_and_the_pending_replays(renv):
    p1 = await deliver(renv, small(3, tag=1))
    p2 = await deliver(renv, small(4, tag=2))
    renv.hub.reconnect()
    await renv.step()                                   # replay of p1 in flight, p2 still pending
    assert renv.payloads[-1] == p1 and renv.view()["replay_buffer_bytes"] == len(p1) + len(p2)

    renv.window = 0
    await replay_acked(renv)                            # the in-flight replay is booked, p2 is dropped
    await renv.step(3)

    assert renv.payloads == [p1, p2, p1]
    assert renv.view()["replay_buffer_bytes"] == 0
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (3, 1)
    renv.hub.reconnect()
    await renv.step(3)
    assert len(renv.hub.published) == 3                  # nothing at the next reconnect either


async def test_turning_the_window_off_before_a_reconnect_replays_nothing_and_back_on_starts_empty(renv):
    await deliver(renv, small(3, tag=1))
    renv.window = 0
    renv.hub.reconnect()
    await renv.step(2)
    renv.window = WINDOW
    renv.hub.reconnect()
    await renv.step(2)

    assert len(renv.hub.published) == 1                  # the old payload was forgotten, not parked
    assert renv.view()["replay_buffer_bytes"] == 0


async def test_an_ack_while_the_window_is_off_drops_what_an_earlier_window_had_buffered(renv):
    await deliver(renv, small(3, tag=1))
    assert renv.view()["replay_buffer_bytes"] > 0
    renv.window = 0

    await deliver(renv, small(4, tag=2))

    assert renv.view()["replay_buffer_bytes"] == 0


async def test_a_smaller_window_applies_to_the_next_reconnect(renv):
    await deliver(renv, small(3, tag=1))
    renv.clock.advance(50)
    renv.window = 30                                    # hot: the payload (50 s old) is now outside

    renv.hub.reconnect()
    await renv.step(2)

    assert len(renv.hub.published) == 1


# ======================================================================
# R2. replay after a reconnect, the window, the buffer cap
# ======================================================================
async def test_an_acked_payload_is_replayed_exactly_once_after_a_reconnect_on_the_same_hub(renv):
    p1 = await deliver(renv, small(3, tag=1))
    assert renv.payloads == [p1]
    renv.hub.reconnect()                                # same object, epoch + 1

    await renv.step()

    assert renv.payloads == [p1, p1]                    # byte-identical payload, sent again
    pub = renv.hub.published[1]
    assert (pub.topic, pub.kind, pub.retain, pub.dedupe) == (REC_T, "rec", False, False)
    assert renv.view()["inflight_rows"] == 3 and renv.view()["replayed_rows"] == 0   # not booked yet
    await replay_acked(renv)
    await renv.step(5)
    assert renv.payloads == [p1, p1]                    # once, not on every tick
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (3, 1)
    assert renv.view()["inflight_rows"] == 0 and renv.view()["error"] == ""


async def test_every_reconnect_replays_the_payloads_still_inside_the_window_once(renv):
    p1 = await deliver(renv, small(3, tag=1))
    for expected in (2, 3):
        renv.hub.reconnect()
        await renv.step()
        await replay_acked(renv)
        assert renv.payloads == [p1] * expected
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (6, 2)


async def test_a_new_hub_object_gets_the_replay_even_with_the_same_epoch_number(renv):
    p1 = await deliver(renv, small(3, tag=1))
    new = DHub(renv.clock, first_mid=500)               # a fresh hub: epoch 1, connected
    assert new.epoch == renv.hub.epoch
    renv.current = new

    await renv.step()

    assert [p.payload for p in new.published] == [p1] and new.published[0].mid == 500
    await replay_acked(renv)
    assert renv.view()["replayed_rows"] == 3 and len(renv.hub.published) == 1


async def test_payloads_replay_oldest_first_and_only_those_inside_the_window(renv):
    old = await deliver(renv, small(2, tag=1))          # age 130 at the reconnect: outside
    renv.clock.advance(100)
    mid = await deliver(renv, small(3, tag=2))           # age 30
    renv.clock.advance(20)
    new = await deliver(renv, small(4, tag=3))           # age 0 ... 20
    renv.clock.advance(10)
    renv.hub.reconnect()

    await renv.step()
    await replay_acked(renv)

    assert renv.payloads == [old, mid, new, mid, new]
    await replay_acked(renv)
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (7, 2)


async def test_the_window_boundary_is_inclusive_one_tick_later_is_out(renv):
    await deliver(renv, small(3, tag=1))
    renv.clock.advance(WINDOW)                          # exactly N seconds old
    renv.hub.reconnect()
    await renv.step()
    assert len(renv.hub.published) == 2                 # still replayed
    await replay_acked(renv)

    renv.clock.advance(0.001)                           # now older than the window
    renv.hub.reconnect()
    await renv.step(3)
    assert len(renv.hub.published) == 2


async def test_a_payload_older_than_the_window_is_not_replayed_and_leaves_the_buffer(renv):
    await deliver(renv, small(3, tag=1))
    renv.clock.advance(WINDOW + 1)
    renv.hub.reconnect()

    await renv.step(3)

    assert len(renv.hub.published) == 1
    assert renv.view()["replay_buffer_bytes"] == 0 and renv.view()["replayed_rows"] == 0


async def test_the_buffer_evicts_the_oldest_payloads_above_the_byte_cap(renv, monkeypatch):
    monkeypatch.setattr(acm_drain, "REPLAY_MAX_BYTES", 1000)
    p = [await deliver(renv, fat(400, tag=i)) for i in (1, 2, 3)]
    assert renv.view()["replay_buffer_bytes"] == 800    # 1200 > 1000: the oldest went

    renv.hub.reconnect()
    await renv.step()
    await replay_acked(renv)
    await replay_acked(renv)

    assert renv.payloads == p + [p[1], p[2]]            # oldest first, p[0] is gone


async def test_a_payload_above_the_cap_is_not_kept_and_does_not_flush_the_others(renv, monkeypatch):
    monkeypatch.setattr(acm_drain, "REPLAY_MAX_BYTES", 1000)
    small_one = await deliver(renv, fat(300, tag=1))
    big = await deliver(renv, fat(1001, tag=2))
    assert len(big) == 1001 and renv.view()["replay_buffer_bytes"] == 300
    renv.hub.reconnect()

    await renv.step()
    await replay_acked(renv)
    await renv.step(3)

    assert renv.payloads == [small_one, big, small_one]  # `big` never replays


async def test_a_payload_exactly_at_the_cap_is_kept(renv, monkeypatch):
    monkeypatch.setattr(acm_drain, "REPLAY_MAX_BYTES", 1000)
    exact = await deliver(renv, fat(1000, tag=1))
    assert renv.view()["replay_buffer_bytes"] == 1000
    renv.hub.reconnect()

    await renv.step()

    assert renv.payloads == [exact, exact]


async def test_the_real_cap_is_two_megabytes_and_five_big_batches_fit_but_six_do_not(renv):
    assert acm_drain.REPLAY_MAX_BYTES == 2_000_000
    payloads = [await deliver(renv, fat(399_000, tag=i)) for i in range(1, 6)]
    assert renv.view()["replay_buffer_bytes"] == 5 * 399_000
    payloads.append(await deliver(renv, fat(399_000, tag=6)))

    assert renv.view()["replay_buffer_bytes"] == 5 * 399_000     # the first one was evicted
    renv.hub.reconnect()
    await renv.step()
    assert renv.payloads[-1] == payloads[1]                      # oldest kept = the 2nd delivered


async def test_replay_buffer_bytes_follows_the_buffer(renv):
    p1 = await deliver(renv, small(3, tag=1))
    assert renv.view()["replay_buffer_bytes"] == len(p1)
    p2 = await deliver(renv, small(5, tag=2))
    assert renv.view()["replay_buffer_bytes"] == len(p1) + len(p2)


# ======================================================================
# R3. first connect / hub identity
# ======================================================================
async def test_nothing_replays_on_the_very_first_connect_and_idle_ticks_never_replay(renv):
    await renv.step(3)                                   # first connect with an empty buffer
    p1 = await deliver(renv, small(3, tag=1))
    await renv.step(10, dt=1.0)                          # same hub, same epoch: no reconnect

    assert renv.payloads == [p1]


async def test_a_hub_that_is_not_connected_yet_replays_nothing_and_the_first_connect_neither(renv):
    renv.hub.connected, renv.hub.epoch = False, 0
    await renv.step(3)
    renv.hub.reconnect()                                 # the first CONNACK: epoch 1

    await renv.step(3)

    assert renv.hub.attempts == 0


async def test_the_replay_waits_for_the_hub_to_be_connected_again(renv):
    p1 = await deliver(renv, small(3, tag=1))
    renv.hub.connected = False
    await renv.step(3)
    assert len(renv.hub.published) == 1                  # offline: nothing is sent

    renv.hub.reconnect()
    await renv.step()

    assert renv.payloads == [p1, p1]


async def test_a_missing_hub_is_harmless_with_a_window_on(renv):
    await deliver(renv, small(3, tag=1))
    renv.current = None

    await renv.step(3)

    assert renv.view()["replayed_rows"] == 0 and renv.view()["error"] == ""


async def test_a_second_reconnect_rebuilds_the_pending_replays_without_duplicating_the_list(renv):
    p1 = await deliver(renv, small(3, tag=1))
    p2 = await deliver(renv, small(4, tag=2))
    renv.hub.reconnect()
    await renv.step()                                    # p1 replay in flight, p2 pending
    renv.hub.connected = False
    renv.hub.reconnect()                                 # the hub dropped again

    await renv.step()                                    # in-flight clock restarts; list rebuilt
    await replay_acked(renv)
    await replay_acked(renv)
    await replay_acked(renv)
    await renv.step(3)

    assert renv.payloads[2:] == [p1, p1, p2]             # one copy of each in the rebuilt list


# ======================================================================
# R4. a replay with no PUBACK follows the forced-reconnect path
# ======================================================================
async def test_a_replay_with_no_puback_forces_a_reconnect_like_a_normal_flight(renv):
    p1 = await deliver(renv, small(3, tag=1))
    renv.hub.reconnect()
    await renv.step()
    assert len(renv.payloads) == 2
    deadline = ack_timeout(len(p1))

    await renv.step(1, dt=deadline - 1)
    assert renv.hub.reconnect_calls == [] and renv.view()["forced_reconnects"] == 0
    await renv.step(1, dt=2)                             # past the ack deadline

    assert len(renv.hub.reconnect_calls) == 1 and renv.view()["forced_reconnects"] == 1
    assert renv.view()["error"] == "no PUBACK, reconnecting"
    assert len(renv.payloads) == 2                       # not re-published by the drain (paho does it)
    assert renv.view()["replayed_rows"] == 0 and renv.view()["sent_rows"] == 3
    renv.hub.reconnect()
    await renv.step()                                    # the ack clock restarts, no new publish
    assert len(renv.payloads) == 2
    await replay_acked(renv)
    assert renv.view()["replayed_batches"] == 1 and renv.view()["error"] == ""
    assert len(renv.calls["acm_outbox_delete"]) == 1      # only the original delivery deleted anything


async def test_the_ack_deadline_of_a_big_replay_payload_grows_with_its_size(renv):
    big = await deliver(renv, fat(300_000, tag=1))
    assert ack_timeout(len(big)) == pytest.approx(20.0)  # 5 s + 300000 / 20000
    renv.hub.reconnect()
    await renv.step()
    assert len(renv.payloads) == 2

    await renv.step(1, dt=16)                            # past the 15 s floor, inside 20 s
    assert renv.hub.reconnect_calls == [] and renv.view()["forced_reconnects"] == 0
    await renv.step(1, dt=5)                             # now past 20 s

    assert len(renv.hub.reconnect_calls) == 1 and renv.view()["forced_reconnects"] == 1


async def test_a_replay_flight_is_dropped_when_the_hub_is_replaced_and_replays_on_the_new_hub(renv):
    p1 = await deliver(renv, small(3, tag=1))
    renv.hub.reconnect()
    await renv.step()                                    # replay in flight on the old hub
    new = DHub(renv.clock, first_mid=900)
    renv.current = new

    await renv.step()

    assert [p.payload for p in new.published] == [p1]    # replayed once on the new hub
    await replay_acked(renv)
    assert renv.view()["replayed_batches"] == 1


# ======================================================================
# R5. replay never touches the outbox and goes before new rows
# ======================================================================
async def test_the_replay_goes_before_new_rows_deletes_nothing_and_never_counts_as_sent(renv):
    p1 = await deliver(renv, small(3, tag=1))
    first_delete = list(renv.calls["acm_outbox_delete"])
    sent = (renv.view()["sent_rows"], renv.view()["sent_batches"])
    new = small(5, tag=2)
    renv.push(new)
    stored = renv.stored()
    renv.hub.reconnect()
    reads = len(renv.calls["acm_outbox_oldest"])

    await renv.step()                                    # replay first, the new rows wait
    assert renv.payloads == [p1, p1]
    assert len(renv.calls["acm_outbox_oldest"]) == reads  # the replay step does not even read the outbox
    await replay_acked(renv)                             # books the replay, then ships the new rows
    assert renv.payloads == [p1, p1, pay(new)]

    assert renv.calls["acm_outbox_delete"] == first_delete   # the replay deleted nothing
    assert renv.stored() == stored                       # the new batch is untouched (not acked yet)
    assert (renv.view()["sent_rows"], renv.view()["sent_batches"]) == sent
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (3, 1)
    renv.ack_last()
    await renv.step()
    assert renv.stored() == [] and renv.view()["sent_rows"] == 8 and renv.view()["sent_batches"] == 2


async def test_the_replay_does_not_change_filtered_rows(renv):
    await deliver(renv, batch_of([row("N1", 0), row("N2", 1)]))
    renv.nodes.blocked = {"N2"}
    renv.hub.reconnect()

    await renv.step()
    await replay_acked(renv)

    assert renv.view()["filtered_rows"] == 0 and renv.view()["replayed_rows"] == 1


# ======================================================================
# R6. blocked nodes, failed publish, one flight at a time
# ======================================================================
async def test_a_replay_payload_is_refiltered_for_nodes_blocked_since(renv):
    original = await deliver(renv, batch_of([row("N1", 0), row("N2", 1), row("N1", 2)]))
    renv.nodes.blocked = {"N2"}
    renv.hub.reconnect()

    await renv.step()

    sent = renv.hub.published[-1].payload
    assert sent != original
    assert [r["node"] for r in json.loads(sent)] == ["N1", "N1"]
    assert sent == json.dumps(json.loads(sent), separators=(",", ":")).encode("utf-8")
    assert renv.view()["inflight_rows"] == 2


async def test_a_replay_payload_with_every_node_blocked_is_skipped_and_the_drain_goes_on(renv):
    await deliver(renv, batch_of([row("N1", 0)]))
    survivor = await deliver(renv, batch_of([row("N3", 1)]))
    later = small(2, node="N3", tag=9)
    renv.push(later)
    renv.nodes.blocked = {"N1"}
    renv.hub.reconnect()
    attempts = renv.hub.attempts
    renv.drain._wake.clear()

    await renv.step()                                    # all-blocked payload: no publish at all
    assert renv.hub.attempts == attempts and renv.view()["inflight_rows"] == 0
    assert renv.drain._wake.is_set()                     # the run loop goes on at once, not after a tick
    await renv.step()                                    # next replay payload
    assert renv.payloads[-1] == survivor
    await replay_acked(renv)                             # books it, then the new row goes out
    assert renv.payloads[-1] == pay(later)
    assert renv.view()["replayed_batches"] == 1


async def test_when_every_replay_payload_is_blocked_the_new_rows_still_flow(renv):
    await deliver(renv, batch_of([row("N1", 0)]))
    renv.nodes.blocked = {"N1"}
    later = small(2, node="N3", tag=9)
    renv.push(later)
    renv.hub.reconnect()

    await renv.step()
    await renv.step()

    assert renv.payloads[-1] == pay(later) and renv.view()["replayed_rows"] == 0


@pytest.mark.parametrize("status", [BUSY, OFFLINE, FULL, ERROR, DUP])
async def test_a_publish_that_is_not_sent_keeps_the_payload_for_the_next_tick(renv, status):
    p1 = await deliver(renv, small(3, tag=1))
    p2 = await deliver(renv, small(4, tag=2))
    renv.hub.reconnect()
    renv.hub.script.append(status)
    attempts = renv.hub.attempts

    await renv.step()
    assert renv.hub.attempts == attempts + 1 and renv.payloads == [p1, p2]
    assert renv.view()["inflight_rows"] == 0

    await renv.step()                                    # retried: the SAME (first) payload goes first
    assert renv.payloads == [p1, p2, p1]
    await replay_acked(renv)
    await replay_acked(renv)
    assert renv.payloads == [p1, p2, p1, p2]
    assert (renv.view()["replayed_rows"], renv.view()["replayed_batches"]) == (7, 2)


async def test_only_one_flight_is_ever_in_the_air_replay_or_normal(renv):
    p1 = await deliver(renv, small(3, tag=1))
    p2 = await deliver(renv, small(4, tag=2))
    new = small(5, tag=3)
    renv.push(new)
    renv.hub.reconnect()
    acked = {p.mid for p in renv.hub.published}         # the two original deliveries are done

    def unacked():
        return [p for p in renv.hub.published if p.mid not in acked]

    await renv.step(4)
    assert [p.payload for p in unacked()] == [p1]       # one replay, nothing else while it waits
    for expected in ([p2], [pay(new)]):
        acked.add(renv.hub.published[-1].mid)
        renv.ack_last()
        await renv.step(4)
        assert [p.payload for p in unacked()] == expected
    assert renv.payloads == [p1, p2, p1, p2, pay(new)]


async def test_a_normal_flight_in_the_air_at_a_reconnect_blocks_the_replay_until_it_is_acked(renv):
    p1 = await deliver(renv, small(3, tag=1))
    inflight = small(4, tag=2)
    renv.push(inflight)
    await renv.step()                                    # a normal flight, not acked
    renv.hub.reconnect()

    await renv.step(4)
    assert renv.payloads == [p1, pay(inflight)]          # no replay while a flight is up
    renv.ack_last()
    await renv.step()                                    # the flight is booked, then the replay goes

    assert renv.payloads == [p1, pay(inflight), p1]      # the replay of p1 goes out first
    assert renv.view()["sent_rows"] == 7
    # CURRENT ACCEPTED BEHAVIOUR (documented spurious duplicate): the batch that was in flight at the
    # reconnect and PUBACKed on the NEW connection is booked into the buffer BEFORE the snapshot, so it is
    # replayed too, although paho already resent it. Odoo dedupes by row identity. If a future change
    # stops replaying it, this assertion must be changed consciously.
    await replay_acked(renv)
    await renv.step(3)
    assert renv.payloads == [p1, pay(inflight), p1, pay(inflight)]
    assert renv.view()["replayed_batches"] == 1 and renv.view()["replayed_rows"] == 3


async def test_a_replay_that_cannot_be_decoded_never_happens_through_a_clean_buffer(renv):
    """The buffer only ever holds payloads this drain published: a replay is always valid JSON."""
    p1 = await deliver(renv, small(3, tag=1))
    renv.hub.reconnect()

    await renv.step()

    assert json.loads(renv.hub.published[-1].payload) == json.loads(p1)


# ======================================================================
# R6b. round-2 regressions (reviewer findings + probe findings of round 1)
# ======================================================================
async def test_a_payload_acked_on_connection_n_is_replayed_on_n_plus_1_even_if_the_ack_is_booked_later(
        renv):
    """Regression (H1): the reconnect snapshot used to be taken BEFORE the PUBACKed flight was booked,
    so a payload acked just before the reconnect was missing from the replay of that very reconnect."""
    batch = small(3, tag=1)
    renv.push(batch)
    await renv.step()                                    # published on connection 1
    renv.ack_last()                                      # PUBACKed on connection 1 ...
    renv.hub.reconnect()                                 # ... the hub reconnects BEFORE the drain books it

    await renv.step()

    assert renv.payloads == [pay(batch), pay(batch)]     # booked, then snapshot, then replayed
    assert renv.view()["sent_rows"] == 3 and renv.stored() == []


async def test_the_snapshot_waits_for_a_booking_that_failed_once_and_still_includes_the_payload(renv):
    """Regression (H1): `_delete` fails after the reconnect -> the step returns early; the booking
    (and with it the snapshot of the new connection) happens on the retry and must contain the batch."""
    batch = small(3, tag=1)
    renv.push(batch)
    await renv.step()
    renv.ack_last()
    renv.hub.reconnect()
    renv.fail["acm_outbox_delete"].append(sqlite3.OperationalError("locked"))

    await renv.step()                                    # delete fails: nothing booked, nothing replayed
    assert renv.payloads == [pay(batch)] and renv.view()["sent_rows"] == 0
    await renv.step(1, dt=acm_drain.RETRY_S + 1)         # retry: booked, snapshot taken, replay out

    assert renv.payloads == [pay(batch), pay(batch)]
    assert renv.view()["sent_rows"] == 3 and renv.stored() == []
    # the failed delete must not have stored the payload: exactly ONE copy in the buffer, ONE replay
    assert renv.view()["replay_buffer_bytes"] == len(pay(batch))
    await replay_acked(renv)
    await renv.step(3)
    assert len(renv.payloads) == 2


async def test_a_replay_waits_for_the_retry_timer_even_with_no_flight_in_the_air(renv):
    """The back-off of an earlier failure also holds the replay back (it is not exempt)."""
    p1 = await deliver(renv, small(3, tag=1))
    renv.drain._retry_after = renv.clock.t + 5           # private on purpose: only a failure sets it
    renv.hub.reconnect()

    await renv.step()
    assert renv.payloads == [p1]                         # snapshot taken, but nothing is published yet
    await renv.step(1, dt=6)

    assert renv.payloads == [p1, p1]


async def test_a_flight_acked_but_held_back_by_the_retry_timer_is_still_in_the_next_snapshot(renv):
    batch = small(3, tag=1)
    renv.push(batch)
    await renv.step()
    renv.ack_last()
    renv.drain._retry_after = renv.clock.t + 5           # an earlier failure's back-off is pending
    renv.hub.reconnect()

    await renv.step()
    assert renv.payloads == [pay(batch)]                 # still waiting for the timer
    await renv.step(1, dt=6)

    assert renv.payloads == [pay(batch), pay(batch)]


async def test_turning_the_window_off_frees_the_buffer_on_an_idle_drain_at_once(renv):
    """Regression (H2): the buffer used to stay (up to 2 MB) until the next ack or reconnect."""
    await deliver(renv, small(3, tag=1))
    assert renv.view()["replay_buffer_bytes"] > 0
    renv.window = 0

    await renv.step()                                    # one idle tick

    assert renv.view()["replay_buffer_bytes"] == 0 and renv.drain._replay == []


@pytest.mark.parametrize("state", ["hub-none", "hub-disconnected"])
async def test_the_idle_release_also_works_while_the_hub_is_missing_or_down(renv, state):
    await deliver(renv, small(3, tag=1))
    if state == "hub-none":
        renv.current = None
    else:
        renv.hub.connected = False
    renv.window = 0

    await renv.step()

    assert renv.view()["replay_buffer_bytes"] == 0


async def test_the_idle_release_also_drops_the_pending_replays_while_the_hub_is_down(renv):
    await deliver(renv, small(3, tag=1))
    await deliver(renv, small(4, tag=2))
    renv.hub.reconnect()
    await renv.step()                                    # replay of the 1st in flight, 2nd pending
    renv.hub.connected = False
    renv.window = 0
    await replay_acked(renv)                             # booked while the hub is down

    assert renv.drain._replay == [] and renv.view()["replay_buffer_bytes"] == 0
    renv.hub.reconnect()
    await renv.step(3)
    assert len(renv.hub.published) == 3                  # the 2nd payload never goes out


async def test_the_buffer_is_kept_while_the_window_is_on_and_the_drain_is_idle(renv):
    p1 = await deliver(renv, small(3, tag=1))

    await renv.step(5, dt=1.0)

    assert renv.view()["replay_buffer_bytes"] == len(p1)


async def test_a_publish_that_raises_does_not_lose_the_replay_payload(renv):
    """Regression (H3): the payload was popped from the pending list before `hub.publish`."""
    p1 = await deliver(renv, small(3, tag=1))
    p2 = await deliver(renv, small(4, tag=2))
    renv.hub.reconnect()
    renv.hub.exc = RuntimeError("boom")

    with pytest.raises(RuntimeError):
        await renv.step()
    assert renv.payloads == [p1, p2]
    renv.hub.exc = None
    await renv.step()                                    # the SAME first payload goes out now

    assert renv.payloads == [p1, p2, p1]
    await replay_acked(renv)
    await replay_acked(renv)
    assert renv.payloads == [p1, p2, p1, p2]
    assert renv.view()["replayed_batches"] == 2


async def test_a_blocked_serials_lookup_that_raises_does_not_lose_the_replay_payload(renv):
    p1 = await deliver(renv, small(3, tag=1))
    renv.hub.reconnect()
    renv.nodes.exc = RuntimeError("db gone")
    attempts = renv.hub.attempts

    with pytest.raises(RuntimeError):
        await renv.step()
    assert renv.hub.attempts == attempts                 # nothing was published
    renv.nodes.exc = None
    await renv.step()

    assert renv.payloads == [p1, p1]


async def test_an_all_blocked_replay_payload_is_popped_and_not_retried(renv):
    await deliver(renv, batch_of([row("N1", 0)]))
    renv.nodes.blocked = {"N1"}
    renv.hub.reconnect()
    renv.drain._wake.clear()

    await renv.step()

    assert renv.drain._replay == [] and renv.drain._wake.is_set()
    renv.nodes.blocked = set()                           # even if the node is unblocked again
    await renv.step(3)
    assert len(renv.hub.published) == 1


# ======================================================================
# R7. AcmUplink wiring: the window is read hot from settings
# ======================================================================
async def test_the_uplink_reads_acm_replay_window_s_from_settings_on_every_use(world, idle_drain):
    up, factory = await boot_active(world)
    hub = factory.hub
    hub.connected = True

    async def deliver_one(tag):
        batch = small(3, tag=tag)
        world.store.acm_outbox_push([batch])
        await up.drain.step()
        hub.kw["on_ack"](factory.recs(hub)[-1][3])
        await up.drain.step()
        return pay(batch)

    assert settings.acm_replay_window_s == 0             # the shipped default: off
    await deliver_one(1)
    hub.epoch += 1
    await up.drain.step()
    assert len(factory.recs(hub)) == 1 and up.drain_view()["replay_buffer_bytes"] == 0

    settings.acm_replay_window_s = 60                    # switched on at runtime (hot reload)
    p2 = await deliver_one(2)
    assert up.drain_view()["replay_buffer_bytes"] == len(p2)
    hub.epoch += 1
    await up.drain.step()
    assert [r[1] for r in factory.recs(hub)][-1] == p2 and len(factory.recs(hub)) == 3
    hub.kw["on_ack"](factory.recs(hub)[-1][3])
    await up.drain.step()
    assert up.drain_view()["replayed_rows"] == 3 and world.store.acm_outbox_stats()["rows"] == 0

    settings.acm_replay_window_s = 0                     # and off again
    hub.epoch += 1
    await up.drain.step()
    assert len(factory.recs(hub)) == 3 and up.drain_view()["replay_buffer_bytes"] == 0


# ======================================================================
# R8. /healthz acm block: counts only
# ======================================================================
HUB_STATES = {"off", "connecting", "connected", "refused", "error", "stopped"}
ENROL_STATES = {"new", "registering", "pending", "active", "rejected", "revoked", "stopped"}
COUNT_KEYS = {"hub_reconnects", "nodes", "outbox_rows", "outbox_dropped", "sent_rows",
              "forced_reconnects", "replayed_rows"}
RUNNING_KEYS = {"state", "enrol", "hub"} | COUNT_KEYS
SECRET_NEEDLES = ("SECRETERRTEXT", "SECRETHUBERR", "SERIALXYZ99", "CHANABC77", "hub.example.test",
                  "wss://", "https://", "odoo.test")


def assert_counts_only(acm, keys, none_ok=()):
    assert set(acm) == keys
    for key, value in acm.items():
        if key == "state":
            assert value == "configured"
        elif key == "enrol":
            assert value in ENROL_STATES
        elif key == "hub":
            assert value in HUB_STATES
        elif key in none_ok and value is None:
            pass                                         # a count that could not be read
        else:
            assert type(value) is int and value >= 0, (key, value)


async def test_healthz_acm_block_is_counts_only_in_the_running_state(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND, ACT)
    await rig.up.link.tick()                             # the (inert) hub exists: host + state
    rig.up.drain.error = "read: SECRETERRTEXT"
    rig.up.drain.sent_rows, rig.up.drain.forced, rig.up.drain.replayed_rows = 7, 3, 5
    rig.up.link.hub.status = lambda: {                   # a refused hub whose error text names the URL
        "state": "refused", "error": "SECRETHUBERR https://u:pw@hub.example.test", "reconnects": 4,
        "connected_since": 0.0, "host": "hub.example.test"}
    rig.up.link._presented = {"SERIALXYZ99", "SERIAL-2"}
    rig.up.nodes.observe("SERIALXYZ99", "CHANABC77")
    rig.up.store.acm_outbox_push([small(3, tag=1)])
    ops = rig.client.get("/ops/api/state").text
    for needle in ("SECRETERRTEXT", "SECRETHUBERR", "hub.example.test", "SERIALXYZ99",
                   rig.up.identity.check_code):
        assert needle in ops, needle                      # the premise: the gated surface DOES show them

    resp = rig.client.get("/healthz")

    acm = resp.json()["acm"]
    assert_counts_only(acm, RUNNING_KEYS)
    assert acm["state"] == "configured" and acm["enrol"] == "active" and acm["hub"] == "refused"
    assert (acm["sent_rows"], acm["forced_reconnects"], acm["replayed_rows"]) == (7, 3, 5)
    assert acm["hub_reconnects"] == 4
    assert (acm["nodes"], acm["outbox_rows"], acm["outbox_dropped"]) == (2, 3, 0)
    for needle in SECRET_NEEDLES + (KEY, KEY_SHA, rig.up.identity.check_code):
        assert needle not in resp.text, needle


async def test_healthz_stays_200_with_every_other_count_when_the_outbox_stats_raise(
        make_rig, monkeypatch, caplog):
    """Regression (H4): a SQLite error in `acm_outbox_stats()` made /healthz answer 500, which the Docker
    HEALTHCHECK reads as an unhealthy container."""
    rig = make_rig("acm")
    await rig.enrol(PEND, ACT)
    await rig.up.link.tick()
    rig.up.drain.sent_rows, rig.up.drain.forced, rig.up.drain.replayed_rows = 7, 3, 5

    def boom():
        raise sqlite3.OperationalError("SECRETDBERR /var/lib/edge/secret.db is locked")

    monkeypatch.setattr(rig.up.store, "acm_outbox_stats", boom)
    with caplog.at_level(logging.WARNING, logger="edge.acm_uplink"):
        resp = rig.client.get("/healthz")

    assert resp.status_code == 200
    acm = resp.json()["acm"]
    assert_counts_only(acm, RUNNING_KEYS, none_ok=("outbox_rows", "outbox_dropped"))
    assert acm["outbox_rows"] is None and acm["outbox_dropped"] is None
    assert (acm["sent_rows"], acm["forced_reconnects"], acm["replayed_rows"]) == (7, 3, 5)
    assert acm["state"] == "configured" and acm["enrol"] == "active" and acm["hub"] == "connecting"
    assert "SECRETDBERR" not in resp.text and "secret.db" not in resp.text
    warnings = [r for r in caplog.records if r.name == "edge.acm_uplink" and r.levelno == logging.WARNING
                and "outbox" in r.getMessage()]
    assert len(warnings) == 1 and warnings[0].exc_info and warnings[0].exc_info[0] is sqlite3.OperationalError
    assert "SECRETDBERR" not in warnings[0].getMessage()


async def test_healthz_logs_the_outbox_stats_failure_at_most_once_per_60_seconds(
        make_rig, monkeypatch, caplog):
    """Regression (reviewer 🟡 on H4): /healthz is public, so a caller polling it while SQLite is broken
    must not be able to multiply the traceback - one WARNING per 60 s of the monotonic clock, the body
    (None counts + 200) unchanged on every call."""
    rig = make_rig("acm")
    await rig.enrol(PEND, ACT)
    await rig.up.link.tick()
    mono = {"t": 0.0}                                    # starts at 0.0: the very first failure must log
    monkeypatch.setattr(acm_uplink, "time", types.SimpleNamespace(
        monotonic=lambda: mono["t"], time=time.time, sleep=time.sleep))

    def boom():
        raise sqlite3.OperationalError("locked")

    monkeypatch.setattr(rig.up.store, "acm_outbox_stats", boom)

    def call_at(t):
        mono["t"] = t
        before = len(caplog.records)
        resp = rig.client.get("/healthz")
        assert resp.status_code == 200
        acm = resp.json()["acm"]
        assert acm["outbox_rows"] is None and acm["outbox_dropped"] is None
        return [r for r in caplog.records[before:] if r.name == "edge.acm_uplink"
                and r.levelno == logging.WARNING and "outbox" in r.getMessage()]

    with caplog.at_level(logging.WARNING, logger="edge.acm_uplink"):
        first = call_at(0.0)
        again_same_instant = call_at(0.0)
        again_inside = call_at(59.9)
        at_the_limit = call_at(60.0)
        inside_the_next = call_at(119.9)
        past_the_next = call_at(120.0)

    assert len(first) == 1 and first[0].exc_info and first[0].exc_info[0] is sqlite3.OperationalError
    assert again_same_instant == [] and again_inside == []        # throttled: no second traceback
    assert len(at_the_limit) == 1                                 # the window is measured from the LAST log
    assert inside_the_next == []
    assert len(past_the_next) == 1


async def test_healthz_reads_the_outbox_counts_again_once_the_stats_work(make_rig, monkeypatch):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    real = rig.up.store.acm_outbox_stats
    monkeypatch.setattr(rig.up.store, "acm_outbox_stats",
                        lambda: (_ for _ in ()).throw(sqlite3.OperationalError("locked")))
    assert rig.client.get("/healthz").json()["acm"]["outbox_rows"] is None
    monkeypatch.setattr(rig.up.store, "acm_outbox_stats", real)
    rig.up.store.acm_outbox_push([small(3, tag=1)])

    acm = rig.client.get("/healthz").json()["acm"]

    assert acm["outbox_rows"] == 3 and acm["outbox_dropped"] == 0


async def test_healthz_acm_block_values_come_from_the_live_counters(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    drain = rig.up.drain
    drain.replayed_rows, drain.replayed_batches, drain.sent_rows = 11, 2, 40

    first = rig.client.get("/healthz").json()["acm"]
    drain.replayed_rows = 12
    second = rig.client.get("/healthz").json()["acm"]

    assert first["replayed_rows"] == 11 and second["replayed_rows"] == 12
    assert first["sent_rows"] == second["sent_rows"] == 40
    assert "replayed_batches" not in first and "replay_buffer_bytes" not in first


async def test_healthz_acm_block_in_the_configured_state_is_just_the_state(make_rig):
    rig = make_rig("acm")                                # URL set, the uplink task not started

    resp = rig.client.get("/healthz")

    assert resp.json()["acm"] == {"state": "configured"}
    for needle in SECRET_NEEDLES:
        assert needle not in resp.text, needle


async def test_healthz_acm_block_in_the_disabled_state_is_just_the_state(make_rig):
    rig = make_rig("acm")
    settings.acm_url = ""

    resp = rig.client.get("/healthz")

    assert resp.json()["acm"] == {"state": "disabled"}


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_healthz_of_the_other_profiles_has_no_acm_key(make_rig, profile):
    rig = make_rig(profile)

    body = rig.client.get("/healthz").json()

    assert "acm" not in body
    assert set(body) == {"ok", "config_rev", "outbox", "outbox_dropped", "outbox_oldest_age_s",
                         "last_odoo_ok_ts", "sources", "mqtt_consumer", "smt"}
