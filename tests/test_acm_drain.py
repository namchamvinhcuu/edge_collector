# -*- coding: utf-8 -*-
"""Tests of the acm outbox drain (plan acm-edge-upgrade, step 12b): `AcmDrain`
(edge_collector/acm_drain.py) - the loop that publishes the oldest outbox batches as ONE `_rec`
message at a time and deletes them only on the PUBACK of that very message.

This file: the drain over a REAL sqlite `Store` (the stored rows are the oracle, read through an
independent connection) and a scripted `DHub` that stands in for `AcmHub` (publish status script,
`connected`, `epoch`, `request_reconnect`), driven with a manual clock - no sleeping, no network.
It also holds the shared fakes (`Env`, `DHub`, helpers) the other two files import.
  test_acm_drain_r2.py: HubLink generation guard, AcmHub.epoch, the REAL paho client over the
  socketpair broker harness, the AcmUplink wiring and /ops.
  test_acm_drain_r3.py: failures (G) and the run() loop (H).

  A  constants and pure helpers          D  PUBACK timeout and forced reconnect
  B  order, merge, limits, ack matching   E  hub replaced / stopped while a batch is in flight
  C  nothing is published while in flight F  blocked (revoked / rejected) nodes filtered at drain time
"""
import asyncio
import json
import logging
import sqlite3
import time
from collections import deque, namedtuple

import pytest

import edge_collector.acm_drain as acm_drain
from edge_collector.acm_drain import AcmDrain, ack_timeout, force_delay
from edge_collector.acm_hub import BUSY, SENT
from edge_collector.acm_rows import BATCH_MAX_BYTES, BATCH_MAX_ROWS
from edge_collector.store import Store

pytestmark = pytest.mark.anyio

CODE = "line_01"
REC_T = "acm/line_01/_rec"
T0 = 1000.0
Pub = namedtuple("Pub", "topic payload retain dedupe kind mid")


@pytest.fixture
def anyio_backend():
    return "asyncio"


# ----------------------------------------------------------------------
# fakes and helpers
# ----------------------------------------------------------------------
class Clock:
    def __init__(self, t=T0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class Nodes:
    """What the drain needs of AcmNodes: `blocked_serials()`."""

    def __init__(self):
        self.blocked = set()
        self.calls = 0
        self.exc = None

    def blocked_serials(self):
        self.calls += 1
        if self.exc is not None:
            raise self.exc
        return set(self.blocked)


class DHub:
    """What the drain needs of an AcmHub. `script` = statuses publish() answers next instead of
    SENT; `reconnect()` plays the network thread's reconnect (connected again, epoch + 1)."""

    def __init__(self, clock, first_mid=100):
        self.code = CODE
        self.clock = clock
        self.connected = True
        self.epoch = 1
        self.published = []                       # recorded SENT publishes
        self.attempts = 0                         # every publish() call
        self.script = deque()
        self.next_mid = first_mid
        self.reconnect_calls = []                 # clock value of every request_reconnect()
        self.exc = None

    def publish(self, topic, payload, *, retain=False, dedupe=False, kind="", dedupe_key=None):
        self.attempts += 1
        if self.exc is not None:
            raise self.exc
        forced = self.script.popleft() if self.script else None
        if forced is not None:
            return forced, (self.next_mid if forced == BUSY else None)
        mid, self.next_mid = self.next_mid, self.next_mid + 1
        self.published.append(Pub(topic, payload, retain, dedupe, kind, mid))
        return SENT, mid

    def request_reconnect(self):
        self.reconnect_calls.append(self.clock.t)

    def reconnect(self):
        self.connected = True
        self.epoch += 1

    @property
    def mids(self):
        return [p.mid for p in self.published]

    def rows(self, i=-1):
        return json.loads(self.published[i].payload)


def row(node="N1", i=0, pad=0):
    out = {"node": node, "ch": "temp", "v": float(i), "ts": "2026-01-01T00:00:00.000Z", "q": "ok",
           "seq": i + 1}
    if pad:
        out["pad"] = "x" * pad
    return out


def batch_of(rows):
    """One outbox batch (payload_json, n_rows, bytes) exactly like `chunk_rows` builds it."""
    payload = json.dumps(rows, separators=(",", ":"), allow_nan=False)
    return (payload, len(rows), len(payload))


def small(n=3, node="N1", tag=0):
    return batch_of([row(node, tag * 100000 + i) for i in range(n)])


def tiny(n, node="N1", tag=0):
    """`n` minimal rows: a big row COUNT (forces separate messages) with a small byte size, so the ack
    deadline stays at its 15 s floor."""
    return batch_of([{"node": node, "seq": tag * 100000 + i} for i in range(n)])


def fat(size, node="N1", tag=0):
    """A one-row batch whose stored payload is EXACTLY `size` bytes."""
    base = len(json.dumps([dict(row(node, tag), pad="")], separators=(",", ":")))
    rows = [row(node, tag, pad=size - base)]
    got = batch_of(rows)
    assert got[2] == size
    return got


def encode(rows):
    return json.dumps(rows, separators=(",", ":")).encode("utf-8")


class Env:
    def __init__(self, tmp_path):
        self.path = tmp_path / "drain.db"
        self.store = Store(self.path)
        self.clock = Clock()
        self.nodes = Nodes()
        self.hub = DHub(self.clock)
        self.current = self.hub
        self.calls = {"acm_outbox_oldest": [], "acm_outbox_delete": []}
        self.fail = {"acm_outbox_oldest": deque(), "acm_outbox_delete": deque()}
        for name in self.calls:
            self._spy(name)
        self.drain = AcmDrain(self.store, self.nodes, lambda: self.current, clock=self.clock)

    def _spy(self, name):
        real = getattr(self.store, name)

        def wrapper(*args, **kwargs):
            self.calls[name].append(args)
            script = self.fail[name]
            exc = script.popleft() if script else None
            if exc is not None:
                raise exc
            return real(*args, **kwargs)

        setattr(self.store, name, wrapper)

    # --- outbox ---------------------------------------------------------
    def push(self, *batches):
        self.store.acm_outbox_push(list(batches))
        return self.ids()

    def stored(self):
        cx = sqlite3.connect(str(self.path))
        try:
            return cx.execute("SELECT id, payload, n_rows, bytes FROM acm_outbox ORDER BY id"
                              ).fetchall()
        finally:
            cx.close()

    def ids(self):
        return [r[0] for r in self.stored()]

    def put_raw(self, payload, n_rows=1):
        """A batch put in behind the Store's back (hand edit / disk fault)."""
        cx = sqlite3.connect(str(self.path))
        cur = cx.execute("INSERT INTO acm_outbox(payload, n_rows, bytes, created_at) VALUES(?,?,?,?)",
                         (payload, n_rows, len(payload), time.time()))
        cx.commit()
        cx.close()
        return cur.lastrowid

    def replace_payload(self, row_id, payload):
        cx = sqlite3.connect(str(self.path))
        cx.execute("UPDATE acm_outbox SET payload=? WHERE id=?", (payload, row_id))
        cx.commit()
        cx.close()

    # --- driving --------------------------------------------------------
    async def step(self, n=1, dt=0.0):
        for _ in range(n):
            if dt:
                self.clock.advance(dt)
            await self.drain.step()

    def ack(self, mid=None):
        self.drain.acked(self.hub.published[-1].mid if mid is None else mid)

    def view(self):
        return self.drain.view()


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


async def until(pred, timeout=3.0, what="condition"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("timed out waiting for %s" % what)


def error_logs(caplog):
    return [r for r in caplog.records if r.name == "edge.acm.drain" and r.levelno >= logging.ERROR]


# ======================================================================
# A. constants and pure helpers
# ======================================================================
@pytest.mark.parametrize("nbytes,expected", [
    (0, 15.0), (1000, 15.0), (100_000, 15.0), (200_000, 15.0), (200_020, 15.001),
    (300_000, 20.0), (400_000, 25.0), (600_000, 35.0), (1_000_000, 55.0)])
def test_ack_timeout_is_max_15_or_5_plus_bytes_over_20000(nbytes, expected):
    assert ack_timeout(nbytes) == pytest.approx(expected)


@pytest.mark.parametrize("fails,expected", [
    (0, 15.0), (1, 15.0), (2, 30.0), (3, 60.0), (4, 60.0), (5, 60.0), (9, 60.0), (200, 60.0)])
def test_force_delay_doubles_from_15_to_a_cap_of_60(fails, expected):
    assert force_delay(fails) == expected


def test_the_documented_constants_are_pinned():
    assert (acm_drain.TICK_S, acm_drain.RETRY_S) == (1.0, 5.0)
    assert (acm_drain.ACK_MIN_S, acm_drain.ACK_BASE_S, acm_drain.ACK_BYTES_PER_S) == (
        15.0, 5.0, 20000.0)
    assert (acm_drain.FORCE_FIRST_S, acm_drain.FORCE_CAP_S) == (15.0, 60.0)
    assert (BATCH_MAX_ROWS, BATCH_MAX_BYTES) == (4000, 400_000)


# ======================================================================
# B. order, merge, limits, ack matching
# ======================================================================
async def test_an_empty_outbox_publishes_nothing_and_has_no_flight(env):
    await env.step(3)

    assert env.hub.attempts == 0 and env.calls["acm_outbox_delete"] == []   # nothing to delete either
    assert env.view() == {"inflight_rows": 0, "inflight_age_s": 0.0, "sent_rows": 0,
                          "sent_batches": 0, "filtered_rows": 0, "unsendable_rows": 0,
                          "forced_reconnects": 0, "replayed_rows": 0, "replayed_batches": 0,
                          "replay_buffer_bytes": 0, "error": ""}


async def test_a_stored_batch_goes_out_as_one_rec_message_and_stays_stored_until_the_ack(env):
    batch = small(3)
    ids = env.push(batch)
    before = env.stored()

    await env.step()
    await env.step(30, dt=0.3)                           # 9 s: still before the 15 s deadline

    assert len(env.hub.published) == 1 and env.hub.attempts == 1
    pub = env.hub.published[0]
    assert (pub.topic, pub.kind, pub.retain) == (REC_T, "rec", False)
    assert pub.payload == batch[0].encode("utf-8")        # compact JSON of the stored rows
    assert env.stored() == before and env.ids() == ids    # NOTHING deleted before the PUBACK
    assert env.calls["acm_outbox_delete"] == []
    assert env.view()["inflight_rows"] == 3 and env.view()["sent_rows"] == 0


async def test_the_oldest_batches_merge_into_one_message_in_order_and_all_go_on_one_ack(env):
    batches = [small(10, tag=t) for t in range(5)]
    ids = env.push(*batches)
    expected = [r for b in batches for r in json.loads(b[0])]

    await env.step()

    assert len(env.hub.published) == 1
    assert env.hub.rows() == expected                    # oldest first, original order, one message
    assert env.ids() == ids

    env.ack()
    await env.step()

    assert env.stored() == [] and env.calls["acm_outbox_delete"] == [tuple([ids])]
    assert env.view()["sent_rows"] == 50 and env.view()["sent_batches"] == 1


@pytest.mark.parametrize("sizes,first,second", [
    ([2000, 2000, 2000], 4000, 2000),
    ([4000, 1], 4000, 1),
    ([2000, 2001], 2000, 2001),
    ([3999, 1, 1], 4000, 1),
], ids=["2+2|2", "4000|1", "2000|2001", "3999+1|1"])
async def test_a_message_never_exceeds_4000_rows_and_4000_is_allowed(env, sizes, first, second):
    env.push(*[small(n, tag=i) for i, n in enumerate(sizes)])

    await env.step()
    env.ack()
    await env.step()                                      # delete + the next batch in ONE step

    assert [len(env.hub.rows(i)) for i in (0, 1)] == [first, second]
    assert len(env.hub.published) == 2
    seqs = [r["seq"] for i in (0, 1) for r in env.hub.rows(i)]
    assert len(seqs) == len(set(seqs)) == sum(sizes)      # every row exactly once, none lost


@pytest.mark.parametrize("sizes,first_batches", [
    ([200_000, 200_000, 1000], 2),          # 400_000 is allowed
    ([200_001, 200_000], 1),                # 400_001 is not
    ([150_000, 150_000, 150_000], 2),
    ([500_000, 1000], 1),                   # one oversized batch still goes, alone
], ids=["exactly-400000", "400001", "150k-x3", "oversized-alone"])
async def test_a_message_never_exceeds_400000_stored_bytes_but_always_carries_one_batch(
        env, sizes, first_batches):
    batches = [fat(s, tag=i) for i, s in enumerate(sizes)]
    env.push(*batches)

    await env.step()

    expected = [r for b in batches[:first_batches] for r in json.loads(b[0])]
    assert env.hub.rows() == expected
    assert len(env.hub.published) == 1


async def test_exactly_one_rec_is_in_flight_while_ticks_kicks_and_reconnects_pass(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))      # 6000 rows: two messages
    await env.step()
    assert len(env.hub.published) == 1

    for _ in range(5):
        env.drain.kick()
        await env.step(dt=0.5)
    env.hub.connected = False                              # the hub drops ...
    await env.step(dt=0.5)
    env.hub.reconnect()                                    # ... and comes back (on_connect)
    for _ in range(10):
        env.drain.kick()
        await env.step(dt=0.5)

    assert len(env.hub.published) == 1 and env.hub.attempts == 1

    env.ack()
    await env.step()
    assert len(env.hub.published) == 2                    # the next batch goes out after the ack
    await env.step(10, dt=0.5)
    assert len(env.hub.published) == 2 and len(env.ids()) == 1   # only the first batch was deleted


async def test_only_the_puback_of_the_flights_own_mid_deletes(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    mid = env.hub.published[0].mid
    stored = env.stored()

    for other in (mid + 1, mid - 1, mid + 1000, 0, 1, 2 ** 15):    # `_state`/`_birth`/`_claim`...
        env.drain.acked(other)
        await env.step()

    assert env.stored() == stored and env.hub.attempts == 1
    assert env.calls["acm_outbox_delete"] == [] and env.view()["sent_rows"] == 0

    env.drain.acked(mid)
    await env.step()

    assert len(env.ids()) == 1 and env.view()["sent_rows"] == 4000
    assert len(env.hub.published) == 2


async def test_an_ack_with_no_flight_is_ignored(env):
    env.push(small(3))

    env.drain.acked(100)                                  # before anything was published
    await env.step()
    assert len(env.hub.published) == 1 and len(env.ids()) == 1   # published, NOT deleted
    env.drain.acked(7)
    await env.step()

    assert len(env.ids()) == 1 and env.calls["acm_outbox_delete"] == []


async def test_the_callback_only_flags_the_ack_and_the_step_deletes_once(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    mid = env.hub.published[0].mid

    env.drain.acked(mid)
    env.drain.acked(mid)                                  # a duplicated PUBACK callback
    assert len(env.ids()) == 2 and env.calls["acm_outbox_delete"] == []   # callback deletes nothing

    await env.step()
    env.drain.acked(mid)                                  # a late repeat, after the next flight began
    await env.step(3)

    assert len(env.calls["acm_outbox_delete"]) == 1       # deleted once, not per callback
    assert len(env.ids()) == 1 and len(env.hub.published) == 2
    assert env.view()["sent_rows"] == 4000 and env.view()["sent_batches"] == 1


async def test_after_the_ack_the_counters_move_and_the_error_clears(env):
    env.push(small(4), small(5))
    await env.step()
    env.clock.advance(15)
    await env.step()                                       # no PUBACK: forced reconnect, error set
    assert env.view()["error"] == "no PUBACK, reconnecting"

    env.ack()
    await env.step()

    view = env.view()
    assert view["sent_rows"] == 9 and view["sent_batches"] == 1
    assert view["forced_reconnects"] == 1 and view["error"] == ""
    assert view["inflight_rows"] == 0


async def test_the_view_reports_the_flight_size_and_age(env):
    env.push(small(7))
    await env.step()

    env.clock.advance(7.3)

    view = env.view()
    assert view["inflight_rows"] == 7 and view["inflight_age_s"] == 7.3


async def test_a_message_carries_the_compact_utf8_json_of_the_rows(env):
    rows = [row("N1", 0), dict(row("N1", 1), v="Ä đ é")]
    env.push(batch_of(rows))

    await env.step()

    assert env.hub.published[0].payload == encode(rows)
    assert b", " not in env.hub.published[0].payload and b": " not in env.hub.published[0].payload


# ======================================================================
# C. nothing is published while a batch is in flight; the later ack goes on
# ======================================================================
async def test_a_kick_on_connect_and_many_steps_publish_nothing_while_in_flight_then_ack_continues(
        env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1), tiny(4000, tag=2))
    await env.step()
    first = env.hub.published[0]

    env.drain.kick()
    await env.step(16, dt=0.5)
    env.hub.connected = False
    await env.step(3, dt=0.5)
    env.hub.reconnect()
    env.drain.kick()
    await env.step(16, dt=0.5)

    assert env.hub.published == [first]                    # not one more message
    assert env.hub.attempts == 1
    assert len(env.ids()) == 3

    env.drain.acked(first.mid)
    await env.step()

    assert [p.mid for p in env.hub.published] == [first.mid, first.mid + 1]
    assert len(env.ids()) == 2                              # only the acked batch is gone
    assert env.hub.rows() == json.loads(tiny(4000, tag=1)[0])


# ======================================================================
# D. PUBACK timeout and the forced reconnect
# ======================================================================
async def test_no_reconnect_before_the_deadline_and_exactly_one_at_it(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    env.push(small(3))
    await env.step()

    env.clock.t = T0 + 14.999
    await env.step()
    assert env.hub.reconnect_calls == [] and env.view()["forced_reconnects"] == 0

    env.clock.t = T0 + 15.0
    await env.step()

    assert env.hub.reconnect_calls == [T0 + 15.0]
    assert env.view()["forced_reconnects"] == 1 and env.view()["error"] == "no PUBACK, reconnecting"
    assert len(env.hub.published) == 1 and env.hub.attempts == 1          # NEVER a second copy
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "3 hàng" in warnings[0].getMessage()
    assert "1" in warnings[0].getMessage().rsplit("lần", 1)[1]
    assert env.ids()                                                       # rows still stored


@pytest.mark.parametrize("size", [300_000, 400_000])
async def test_the_deadline_grows_with_the_size_of_the_message(env, size):
    env.push(fat(size))
    await env.step()
    timeout = max(15.0, 5.0 + len(env.hub.published[0].payload) / 20000.0)
    assert timeout > 19.9

    env.clock.t = T0 + timeout - 0.01
    await env.step()
    assert env.hub.reconnect_calls == []

    env.clock.t = T0 + timeout
    await env.step()
    assert env.hub.reconnect_calls == [T0 + timeout]


async def test_a_timeout_never_publishes_a_second_copy_however_long_the_hub_stays_silent(env):
    env.push(small(3), small(4))
    await env.step()

    await env.step(400, dt=1.0)

    assert len(env.hub.published) == 1 and env.hub.attempts == 1
    assert len(env.hub.reconnect_calls) >= 5
    assert len(env.ids()) == 2 and env.calls["acm_outbox_delete"] == []


async def test_forced_reconnects_without_a_reconnect_are_spaced_15_30_60_60(env):
    env.push(small(3))
    await env.step()

    await env.step(200, dt=1.0)

    offsets = [t - T0 for t in env.hub.reconnect_calls]
    assert offsets == [15.0, 30.0, 60.0, 120.0, 180.0]      # gaps 15, 30, 60, 60
    assert env.view()["forced_reconnects"] == 5


async def test_forced_reconnects_with_a_real_reconnect_in_between_keep_the_same_spacing(env):
    env.push(small(3))
    await env.step()
    down = False

    for _ in range(190):
        env.clock.advance(1.0)
        if down:                                           # the hub needed 1 s to come back
            env.hub.reconnect()
            down = False
        await env.drain.step()
        if env.hub.reconnect_calls and len(env.hub.reconnect_calls) > env.hub.epoch - 1:
            env.hub.connected = False
            down = True

    offsets = [t - T0 for t in env.hub.reconnect_calls]
    assert offsets == [15.0, 31.0, 61.0, 121.0, 181.0]      # gaps 16, 30, 60, 60: never tighter
    assert len(env.hub.published) == 1 and env.hub.attempts == 1


async def test_the_ack_clock_is_paused_while_disconnected_and_restarts_after_the_reconnect(env):
    env.push(small(3))
    await env.step()
    env.clock.t = T0 + 5
    env.hub.connected = False

    await env.step(100, dt=10.0)                            # 1000 s offline
    assert env.hub.reconnect_calls == [] and env.view()["forced_reconnects"] == 0

    env.hub.reconnect()                                     # epoch changes
    await env.step()
    reconnected = env.clock.t
    env.clock.t = reconnected + 14.9
    await env.step()
    assert env.hub.reconnect_calls == []                    # the clock restarted from zero

    env.clock.t = reconnected + 15.0
    await env.step()
    assert env.hub.reconnect_calls == [reconnected + 15.0]
    assert len(env.hub.published) == 1


async def test_an_epoch_change_restarts_the_ack_clock_even_if_no_disconnect_was_seen(env):
    env.push(small(3))
    await env.step()
    env.clock.t = T0 + 10
    env.hub.epoch += 1                                      # reconnected between two ticks
    await env.step()                                        # restart point: T0 + 10

    env.clock.t = T0 + 15.0                                 # the ORIGINAL deadline
    await env.step()
    assert env.hub.reconnect_calls == []

    env.clock.t = T0 + 24.9
    await env.step()
    assert env.hub.reconnect_calls == []
    env.clock.t = T0 + 25.0
    await env.step()
    assert env.hub.reconnect_calls == [T0 + 25.0]


async def test_a_successful_ack_resets_the_spacing_back_to_15(env):
    env.push(tiny(4000, tag=0), tiny(4000, tag=1))
    await env.step()
    await env.step(61, dt=1.0)
    assert [t - T0 for t in env.hub.reconnect_calls] == [15.0, 30.0, 60.0]    # grown to 60

    env.ack()
    await env.step()                                       # delete + next flight published now
    published_at = env.clock.t
    assert len(env.hub.published) == 2
    env.hub.reconnect_calls.clear()

    await env.step(40, dt=1.0)

    assert [t - published_at for t in env.hub.reconnect_calls] == [15.0, 30.0]   # back to 15, 15


async def test_a_flight_that_is_acked_late_is_still_deleted_after_forced_reconnects(env):
    env.push(small(3))
    await env.step()
    await env.step(40, dt=1.0)
    assert env.hub.reconnect_calls

    env.ack()
    await env.step()

    assert env.stored() == [] and len(env.hub.published) == 1


# ======================================================================
# E. hub replaced / stopped while a batch is in flight
# ======================================================================
async def test_a_replaced_hub_forgets_the_flight_and_the_rows_go_out_again_as_a_new_message(env):
    batch = small(5)
    env.push(batch)
    await env.step()
    old = env.hub
    old_mid = old.published[0].mid
    stored = env.stored()

    new = DHub(env.clock, first_mid=500)
    env.current = new
    await env.step()

    assert len(old.published) == 1 and old.reconnect_calls == []      # the old hub is left alone
    assert len(new.published) == 1 and new.published[0].payload == batch[0].encode("utf-8")
    assert new.published[0].topic == REC_T and new.published[0].kind == "rec"
    assert env.stored() == stored                                    # rows still in the outbox

    env.drain.acked(old_mid)                                         # the PUBACK of the OLD message
    await env.step()
    assert env.stored() == stored and env.view()["sent_rows"] == 0

    env.drain.acked(new.published[0].mid)
    await env.step()
    assert env.stored() == [] and env.view()["sent_rows"] == 5


async def test_a_stopped_hub_forgets_the_flight_and_nothing_goes_out_until_a_hub_is_back(env):
    env.push(small(5))
    await env.step()
    old_mid = env.hub.published[0].mid

    env.current = None
    await env.step(5, dt=1.0)

    assert env.view()["inflight_rows"] == 0 and len(env.ids()) == 1
    env.drain.acked(old_mid)
    await env.step()
    assert len(env.ids()) == 1                                      # a stale ack deletes nothing
    assert env.hub.attempts == 1

    fresh = DHub(env.clock, first_mid=900)
    fresh.connected = False
    env.current = fresh
    await env.step(3)
    assert fresh.attempts == 0                                       # not connected yet

    fresh.connected = True
    await env.step()
    assert len(fresh.published) == 1 and fresh.published[0].mid == 900


async def test_the_forgotten_flight_does_not_keep_its_ack_clock(env):
    env.push(small(5))
    await env.step()
    env.clock.advance(12)
    new = DHub(env.clock)
    env.current = new
    await env.step()                                        # re-sent at T0 + 12

    env.clock.advance(14.75)
    await env.step()
    assert new.reconnect_calls == []                         # a fresh 15 s, not the old deadline

    env.clock.advance(0.25)
    await env.step()
    assert len(new.reconnect_calls) == 1 and env.hub.reconnect_calls == []


# ======================================================================
# F. blocked (revoked / rejected) nodes are filtered at DRAIN time
# ======================================================================
async def test_a_partially_blocked_batch_goes_out_without_the_blocked_rows_and_is_stored_intact(env):
    rows = [row("N1", 0), row("BAD", 1), row("N1", 2), row("BAD", 3), row("N2", 4)]
    env.push(batch_of(rows))
    env.nodes.blocked = {"BAD"}
    before = env.stored()

    await env.step()

    assert env.hub.rows() == [rows[0], rows[2], rows[4]]
    assert env.stored() == before                           # the stored batch is byte-identical
    assert env.view()["inflight_rows"] == 3 and env.view()["filtered_rows"] == 0

    env.clock.advance(20)                                    # a timeout does not rewrite it either
    await env.step()
    assert env.stored() == before

    env.ack()
    await env.step()

    assert env.stored() == []                                # the WHOLE stored batch goes on the ack
    assert env.view()["sent_rows"] == 3 and env.view()["filtered_rows"] == 2


async def test_filtered_rows_are_counted_once_even_if_the_message_is_sent_again(env):
    env.push(batch_of([row("N1", 0), row("BAD", 1), row("BAD", 2)]))
    env.nodes.blocked = {"BAD"}
    await env.step()
    env.current = DHub(env.clock, first_mid=700)             # forces a re-send
    await env.step()
    assert env.view()["filtered_rows"] == 0                   # counted at the ack, not per publish

    env.drain.acked(700)
    await env.step()

    assert env.view()["filtered_rows"] == 2 and env.view()["sent_rows"] == 1


async def test_a_batch_whose_rows_are_all_blocked_is_deleted_without_any_publish(env):
    env.push(batch_of([row("BAD", 0), row("BAD2", 1), row("BAD", 2)]))
    env.nodes.blocked = {"BAD", "BAD2"}

    await env.step()

    assert env.hub.attempts == 0 and env.stored() == []
    assert env.view()["filtered_rows"] == 3 and env.view()["sent_rows"] == 0
    assert env.view()["inflight_rows"] == 0 and env.view()["sent_batches"] == 0


async def test_an_all_blocked_batch_does_not_hold_back_the_good_batch_behind_it(env):
    # the all-blocked batch alone fills the message limit so it is NOT merged with the next one
    env.push(batch_of([row("BAD", i) for i in range(4000)]), small(3, node="N1", tag=9))
    env.nodes.blocked = {"BAD"}

    await env.step()                                         # deletes the all-blocked batch
    assert env.hub.attempts == 0 and len(env.ids()) == 1
    await env.step()                                         # the good one goes out

    assert len(env.hub.published) == 1 and len(env.hub.rows()) == 3
    assert env.view()["filtered_rows"] == 4000


async def test_an_all_blocked_batch_merged_with_a_good_one_is_filtered_and_both_go_on_the_ack(env):
    bad, good = batch_of([row("BAD", 0), row("BAD", 1)]), small(3, tag=5)
    env.push(bad, good)
    env.nodes.blocked = {"BAD"}

    await env.step()

    assert env.hub.rows() == json.loads(good[0])
    env.ack()
    await env.step()
    assert env.stored() == [] and env.view()["filtered_rows"] == 2 and env.view()["sent_rows"] == 3


async def test_a_node_blocked_after_it_was_queued_is_skipped_at_the_next_drain(env):
    first, second = batch_of([row("N1", 0), row("N2", 1)]), batch_of([row("N1", 2), row("N2", 3)])
    env.push(first, second)
    await env.step()
    assert [r["node"] for r in env.hub.rows()] == ["N1", "N2", "N1", "N2"]
    env.ack()
    env.nodes.blocked = {"N2"}                               # revoked while the next batch waits
    env.push(batch_of([row("N1", 4), row("N2", 5)]))
    await env.step()

    assert [r["node"] for r in env.hub.rows()] == ["N1"]
    assert env.hub.rows()[0]["seq"] == 5


async def test_the_blocked_set_is_read_again_for_every_message(env):
    env.push(tiny(4000, node="N2", tag=0), tiny(4000, node="N2", tag=1))
    await env.step()
    assert len(env.hub.rows()) == 4000
    calls = env.nodes.calls
    env.nodes.blocked = {"N2"}
    env.ack()

    await env.step()                                          # the second batch is all-blocked now

    assert env.nodes.calls == calls + 1
    assert env.stored() == [] and env.view()["filtered_rows"] == 4000
    assert len(env.hub.published) == 1


async def test_an_error_reading_the_blocked_set_does_not_publish_unfiltered_rows(env, caplog):
    caplog.set_level(logging.DEBUG, logger="edge.acm.drain")
    env.push(small(3, node="BAD"))
    env.nodes.exc = RuntimeError("nodes broken")

    with pytest.raises(RuntimeError):
        await env.drain.step()                               # run() catches this (section H)

    assert env.hub.attempts == 0 and len(env.ids()) == 1


