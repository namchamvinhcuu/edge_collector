# -*- coding: utf-8 -*-
"""F5: a graceful stop of `HubLink` reports every PRESENTED node offline (`HubLink._offline_all`).

Why: Odoo changes a node's `online` only on that node's OWN `_state`; the edge-level `_state offline`
does not touch nodes (measured live: edge offline, node still online). So `HubLink.stop()` publishes a
retained QoS1 `acm/<code>/<serial>/_state` = b"offline" for every node presented on this connection,
BEFORE `hub.stop` (the hub then publishes the edge's own `offline` from `_graceful_close`).

Most tests use the recording `FakeHub` / `Rig` of test_acm_hub_link.py; the last one runs a REAL
`HubLink` over the REAL `AcmHub` + the REAL paho 1.6.1 `Client` (socketpair broker harness of
test_acm_hub_r2.py, no network) and checks the order of the packets ON THE WIRE."""
import asyncio
import logging
import re
import threading
import time
import types

import pytest

import edge_collector.acm_hub as acm_hub
from edge_collector.acm_hub import (
    ERROR, FULL, OFFLINE, SHUTDOWN_FLUSH_S, STOP_WRITE_GRACE_S, WS_WRITE_WAIT_S, AcmHub)
from edge_collector.acm_hub_link import HubLink
from edge_collector.acm_rows import NodeLiveness

from test_acm_drain import batch_of, until
from test_acm_enrol import KEY, _env, _idle_loop, anyio_backend  # noqa: F401  (autouse fixtures)
from test_acm_hub_conn import CODE, URL  # noqa: F401
from test_acm_hub_link import (  # noqa: F401  (shared fakes / fixtures)
    Clock, StubNodes, _idle_hub_run, node, rig)
from test_acm_hub_r2 import STATE_T, WirePaho
from test_acm_hub_ws import fake_time, patched, wide_rows, ws_env  # noqa: F401  (shared fixtures / helpers)

pytestmark = pytest.mark.anyio

URL2 = URL.replace("hub.", "hub2.")
# presentation order is NOT sorted, and 8 nodes make "the set happened to iterate sorted" ~1/40000
SERIALS = ["n3", "n1", "n7", "n2", "n5", "n8", "n4", "n6"]
SORTED = sorted(s.upper() for s in SERIALS)


def state_t(serial):
    return "acm/line_01/%s/_state" % serial


def offline_events(serials):
    return [("pub", state_t(s), b"offline") for s in serials]


async def online_rig(rig, serials=SERIALS, **kw):
    """A connected hub with every node presented as ONLINE (not offline: an offline `_state` queued at
    presentation would make the stop-time offline a DUP and hide the very thing under test)."""
    r = rig(nodes=StubNodes(*[node(s) for s in serials]), **kw)
    for s in serials:
        r.liveness.note_good(s.upper())
    hub = await r.up()
    await r.link.tick()
    assert r.link._presented == {s.upper() for s in serials}          # premise: all presented
    assert all(p[1] == b"online" for p in hub.published if p[0].endswith("/_state")
               and p[0] != STATE_T)
    hub.ack_all()
    hub.published.clear()
    hub.dedupe_keys.clear()
    hub.attempts = 0                                   # from here on only what the test provokes counts
    real = hub.publish

    def traced(topic, payload, **kw):
        r.factory.events.append(("pub", topic, payload))
        return real(topic, payload, **kw)

    hub.publish = traced
    return r, hub


# ======================================================================
# 1-2. what is published, in which order, relative to hub.stop
# ======================================================================
async def test_stop_while_connected_reports_each_presented_node_offline_in_sorted_order_before_the_hub_stops(
        rig):
    r, hub = await online_rig(rig)
    events = r.factory.events
    mark = len(events)

    await r.link.stop()

    assert events[mark:] == offline_events(SORTED) + [("stop", URL)]
    assert hub.stop_threads and r.link.hub is None


async def test_the_offline_message_is_exactly_the_retained_deduped_node_state_topic(rig):
    r, hub = await online_rig(rig, serials=["n1"])

    await r.link.stop()

    # (topic, payload, retain, dedupe, kind): QoS1 is what AcmHub.publish always uses
    assert hub.published == [("acm/line_01/N1/_state", b"offline", True, True, "")]
    assert hub.dedupe_keys == ["acm/line_01/N1/_state"]


async def test_the_offline_goes_out_for_nodes_that_were_online_never_an_online_message(rig):
    r, hub = await online_rig(rig)

    await r.link.stop()

    assert [p[1] for p in hub.published] == [b"offline"] * len(SERIALS)


# ======================================================================
# 3. only PRESENTED nodes
# ======================================================================
async def test_a_node_that_was_not_presented_gets_nothing(rig):
    r, hub = await online_rig(rig, serials=["n1"])
    r.nodes.nodes.append(node("n2"))                  # in the table, never announced on this connection
    assert r.link._presented == {"N1"}

    await r.link.stop()

    assert hub.topics() == ["acm/line_01/N1/_state"]


# ======================================================================
# 4. not connected -> no path to report, but the stop still happens
# ======================================================================
async def test_stop_while_not_connected_publishes_nothing_and_still_stops_the_hub(rig):
    r, hub = await online_rig(rig)
    hub.connected = False                              # e.g. dropped, reconnect pending
    events = r.factory.events
    mark = len(events)

    await r.link.stop()

    assert hub.published == [] and hub.attempts == 0   # not even an attempt
    assert events[mark:] == [("stop", URL)]
    assert len(hub.stop_threads) == 1 and r.link.hub is None and r.link._presented == set()


# ======================================================================
# 5. best effort: a failing publish never prevents the stop
# ======================================================================
async def test_full_offline_and_error_answers_do_not_stop_the_remaining_nodes_nor_the_hub_stop(rig):
    r, hub = await online_rig(rig)
    hub.script.extend([FULL, OFFLINE, ERROR])          # the first three nodes' publishes are refused
    events = r.factory.events
    mark = len(events)

    await r.link.stop()                                # must not raise

    assert hub.attempts == len(SERIALS)                # every node was still tried
    assert events[mark:] == offline_events(SORTED) + [("stop", URL)]
    assert hub.topics() == [state_t(s) for s in SORTED[3:]]       # the refused ones never queued


async def test_an_exception_out_of_publish_is_contained_logged_once_and_the_hub_still_stops(
        rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    traced = hub.publish

    def boom(topic, payload, **kw):
        if "/N3/" in topic:
            raise RuntimeError("publish blew up")
        return traced(topic, payload, **kw)

    hub.publish = boom
    events = r.factory.events
    mark = len(events)

    await r.link.stop()                                # must not raise

    # round 2: one failing node no longer skips the later ones (N3 raised; it is not recorded)
    assert events[mark:] == offline_events([s for s in SORTED if s != "N3"]) + [("stop", URL)]
    assert len(hub.stop_threads) == 1 and r.link.hub is None and r.link._lingering is None
    traces = [rec for rec in caplog.records
              if rec.name == "edge.acm.hublink" and rec.exc_info and rec.levelno == logging.ERROR]
    assert len(traces) == 1 and "offline" in traces[0].getMessage()
    assert r.link._exc_logged == {"RuntimeError"}


def count_warnings(caplog):
    """[count] of every 'N node(s) not reported offline' warning of the hub link (the logger of HubLink)."""
    out = []
    for rec in caplog.records:
        if rec.name == "edge.acm.hublink" and rec.levelno == logging.WARNING:
            found = re.match(r"profile acm: (\d+) node chưa báo được offline khi dừng", rec.getMessage())
            assert found, rec.getMessage()                 # no other WARNING is expected on this path
            out.append(int(found.group(1)))
    return out


@pytest.mark.parametrize("status", [FULL, OFFLINE, ERROR], ids=["full", "offline", "error"])
async def test_one_refused_node_logs_one_warning_counting_one(rig, caplog, status):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    hub.script.append(status)

    await r.link.stop()

    assert count_warnings(caplog) == [1]


async def test_three_refused_statuses_log_ONE_warning_counting_three(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    hub.script.extend([FULL, OFFLINE, ERROR])

    await r.link.stop()

    assert count_warnings(caplog) == [3]
    assert len(hub.stop_threads) == 1


async def test_exceptions_and_refused_statuses_are_counted_together_in_one_warning(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    traced = hub.publish
    hub.script.append(FULL)                            # N1 refused

    def boom(topic, payload, **kw):
        if "/N3/" in topic or "/N5/" in topic:
            raise RuntimeError("blew up")
        return traced(topic, payload, **kw)

    hub.publish = boom

    await r.link.stop()

    assert count_warnings(caplog) == [3]               # N1 (FULL) + N3 + N5 (exceptions)
    errors = [rec for rec in caplog.records if rec.name == "edge.acm.hublink" and rec.exc_info]
    assert len(errors) == 1                            # the traceback stays once per exception class


async def test_one_raising_node_is_counted_once_and_the_rest_are_still_reported(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    traced = hub.publish

    def boom(topic, payload, **kw):
        if "/N1/" in topic:                            # the FIRST node raises
            raise RuntimeError("blew up")
        return traced(topic, payload, **kw)

    hub.publish = boom

    await r.link.stop()

    assert count_warnings(caplog) == [1]
    assert hub.topics() == [state_t(s) for s in SORTED[1:]]      # all seven later nodes went out


async def test_no_warning_when_every_node_was_reported_or_is_a_duplicate_or_is_invalid(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig, serials=["n1", "n2"])
    hub.queued["acm/line_01/N1/_state"] = b"offline"   # an un-acked identical copy: answers DUP = fine
    r.link._presented.add("bad/serial")                # skipped, not a failure

    await r.link.stop()

    assert count_warnings(caplog) == []
    assert hub.topics() == ["acm/line_01/N2/_state"]


async def test_no_warning_when_the_hub_is_not_connected(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig)
    hub.connected = False

    await r.link.stop()

    assert count_warnings(caplog) == []


async def test_the_same_failure_on_a_later_stop_adds_no_second_traceback(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r, hub = await online_rig(rig, serials=["n1"])
    hub.publish = lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("x"))
    await r.link.stop()
    r.link.hub, r.link._presented = hub, {"N1"}        # a hub is "up" again with a node presented

    await r.link.stop()

    assert len([rec for rec in caplog.records if rec.exc_info
                and rec.name == "edge.acm.hublink"]) == 1
    assert len(hub.stop_threads) == 2                  # both stops still happened


# ======================================================================
# 6. an invalid serial is skipped
# ======================================================================
async def test_an_invalid_serial_in_presented_is_skipped_and_the_valid_ones_still_reported(rig):
    r, hub = await online_rig(rig, serials=["n1", "n2"])
    r.link._presented.update({"bad/serial", "a b", "", "#", "+", "x" * 65, "-lead"})

    await r.link.stop()

    assert hub.topics() == ["acm/line_01/N1/_state", "acm/line_01/N2/_state"]


# ======================================================================
# 7-8. nothing to do / idempotent
# ======================================================================
async def test_stop_with_no_hub_is_a_no_op(rig, monkeypatch):
    r = rig()
    called = []
    monkeypatch.setattr(HubLink, "_offline_all", lambda *a: called.append(a))

    await r.link.stop()                                # never started

    assert called == [] and r.factory.hubs == [] and r.factory.events == []
    assert r.link.hub is None and r.link._presented == set()


async def test_after_stop_presented_is_empty_and_a_second_stop_publishes_nothing(rig):
    r, hub = await online_rig(rig)
    await r.link.stop()
    assert r.link._presented == set() and r.link.hub is None
    events = r.factory.events
    mark, sent = len(events), len(hub.published)

    await r.link.stop()

    assert events[mark:] == [] and len(hub.published) == sent
    assert len(hub.stop_threads) == 1                  # the hub was stopped once


# ======================================================================
# 9. the tick() paths: revoked / changed target stop the old hub the same way
# ======================================================================
async def test_a_revoked_target_reports_the_nodes_offline_once_before_the_hub_stops(rig):
    r, hub = await online_rig(rig)
    events = r.factory.events
    mark = len(events)
    r.target = None                                    # rejected / revoked

    await r.link.tick()

    assert events[mark:] == offline_events(SORTED) + [("stop", URL)]
    await r.link.tick()                                # the next beats add nothing
    await r.link.tick()
    assert events[mark:] == offline_events(SORTED) + [("stop", URL)]
    assert r.link.hub is None and r.link._presented == set()


async def test_a_changed_target_reports_the_old_hubs_nodes_offline_once_then_builds_the_new_hub(rig):
    r, hub = await online_rig(rig)
    events = r.factory.events
    mark = len(events)
    r.target = (CODE, URL2)

    await r.link.tick()

    assert events[mark:] == offline_events(SORTED) + [("stop", URL), ("new", URL2), ("start", URL2)]
    new = r.factory.hub
    assert new is not hub and new.url == URL2 and new.published == []   # the new hub starts clean
    assert hub.topics() == [state_t(s) for s in SORTED]                 # once each on the OLD hub


async def test_a_dead_hub_thread_found_by_tick_goes_through_the_same_stop(rig):
    # `tick` -> `stop()` for a hub whose network thread died while status still said connected:
    # the report is only attempted, the stop and the cooldown happen
    r, hub = await online_rig(rig)
    hub.die()

    await r.link.tick()

    assert r.link.hub is None and r.link.error == "hub thread died"
    assert len(hub.stop_threads) == 1


# ======================================================================
# 10. the REAL paho client: the order of the packets on the wire
# ======================================================================
EXPECTED_WIRE = ([(state_t(s), b"offline", 1, True) for s in SORTED]
                 + [(STATE_T, b"offline", 1, True)])


async def wire_case(monkeypatch, ws):
    """One full scenario on the REAL hub + paho: 8 online nodes presented, then `link.stop()` right
    after the offlines were queued. -> (the (topic, payload, qos, retain) of every PUBLISH written
    by the stop, the packet kinds of the whole connection, hub log of leaked threads)."""
    monkeypatch.setattr(acm_hub, "LOOP_S", 0.05)
    clients, hubs = [], []

    def client_factory(**kwargs):
        client = WirePaho(**kwargs)
        client.ws = ws
        clients.append(client)
        return client

    def hub_factory(code, key, url, loop=None, **kw):
        hub = AcmHub(code, key, url, loop, client_factory=client_factory, **kw)
        hubs.append(hub)
        return hub

    clock = Clock()
    link = HubLink(lambda: (CODE, URL), lambda: KEY, StubNodes(*[node(s) for s in SERIALS]),
                   hub_factory=hub_factory, ip_fn=lambda: "10.0.0.5")
    link.liveness = NodeLiveness(offline_s=30.0, clock=clock)
    for s in SERIALS:
        link.liveness.note_good(s.upper())
    try:
        await link.tick()
        await until(lambda: hubs and hubs[0].connected, timeout=5.0, what="the hub to connect")
        peer = clients[0].peers[0]
        await until(lambda: link._due, timeout=5.0, what="on_connected to reach the link")
        await link.tick()                                           # presents every node
        assert link._presented == set(SORTED)                       # premise
        await until(lambda: len([p for p in peer.publishes() if p[0].endswith("/_birth")])
                    == len(SERIALS), timeout=5.0, what="every node announced on the wire")
        await until(lambda: not hubs[0]._copies, timeout=5.0, what="every publish acked")
        before = len(peer.publishes())

        await link.stop()
        peer.thread.join(3.0)                                       # EOF seen: the capture is complete
        assert not peer.thread.is_alive()
    finally:
        await link.stop()
        for hub in hubs:
            await asyncio.to_thread(hub.stop, 4.0)
        for client in clients:
            for peer_ in client.peers:
                peer_.close()

    wire = [(p[0], p[1], p[2], p[3]) for p in peer.publishes()[before:]]
    leaked = [t.name for t in threading.enumerate() if t.name in ("acm-hub", "wire-peer")
              and t.is_alive()]
    return wire, peer.kinds(), leaked


@pytest.mark.parametrize("ws", [False, True], ids=["plain", "websocket"])
async def test_on_the_wire_every_node_offline_is_written_before_the_edge_offline(monkeypatch, ws):
    wire, kinds, leaked = await wire_case(monkeypatch, ws)

    # the node offlines (sorted), then the edge's own offline: QoS1, retained, in this exact order
    assert wire == EXPECTED_WIRE
    assert kinds[-1] == 14                                          # DISCONNECT last: clean close
    assert leaked == []


async def test_on_the_wire_the_websocket_stop_race_is_closed_ten_times_in_a_row(monkeypatch):
    # F5 round 2: stop() lands while the network thread is writing the FIRST queued packet; before the
    # grace period that aborted the write and lost every node offline AND the edge offline (12/12 red)
    results = [await wire_case(monkeypatch, True) for _ in range(10)]

    assert [r[0] == EXPECTED_WIRE for r in results] == [True] * 10
    assert [r[1][-1] for r in results] == [14] * 10
    assert [r[2] for r in results] == [[]] * 10


# ======================================================================
# 11. AcmHub.stop() + the websocket write: the grace period (STOP_WRITE_GRACE_S)
# ======================================================================
def stopped_hub(clock, **kw):
    """A patched wrapper whose hub had stop() called `now` (what stop() does: the mark, then the flag)."""
    hub, wrapper, raw = patched(**kw)
    hub._stop_at = clock.now
    hub._stop.set()
    return hub, wrapper, raw


def test_the_grace_constant_and_the_initial_mark_are_pinned():
    hub = AcmHub(CODE, KEY, URL, client_factory=lambda **kw: None)

    assert STOP_WRITE_GRACE_S == 1.0 and hub._stop_at == 0.0
    assert STOP_WRITE_GRACE_S + SHUTDOWN_FLUSH_S < SHUTDOWN_FLUSH_S + 3.0   # the grace fits in stop()'s timeout


def test_stop_records_the_mark_BEFORE_it_sets_the_flag(fake_time):
    hub = AcmHub(CODE, KEY, URL, client_factory=lambda **kw: None)
    seen = []

    class Recording(threading.Event):
        def set(self):
            seen.append(hub._stop_at)                   # what the network thread would read on seeing it
            super().set()

    hub._stop = Recording()

    assert hub.stop() is True

    assert seen == [fake_time.now] and hub._stop_at == fake_time.now and fake_time.now == 100.0


def test_a_flag_set_directly_without_stop_still_aborts_the_write_at_once(fake_time):
    hub, wrapper, raw = patched(stop=True)              # `_stop.set()` only: `_stop_at` stays 0.0
    assert hub._stop_at == 0.0

    with pytest.raises(ConnectionAbortedError, match="stopping"):
        wrapper._send_impl(b"abc")

    assert raw.sent == b"" and fake_time.selects == []  # not a byte written, not a single wait


def test_a_write_long_after_stop_is_aborted_at_once(fake_time):
    hub, wrapper, raw = stopped_hub(fake_time, default=BlockingIOError())
    hub._stop_at = fake_time.now - 5.0                  # the grace has long run out

    with pytest.raises(ConnectionAbortedError, match="stopping"):
        wrapper._send_impl(b"abc")

    assert raw.sent == b"" and fake_time.selects == []


def test_a_blocked_write_is_waited_for_the_grace_period_then_aborted(fake_time):
    hub, wrapper, raw = stopped_hub(fake_time, default=BlockingIOError())
    began = fake_time.now

    with pytest.raises(ConnectionAbortedError, match="stopping"):     # NOT the 30 s "stalled" error
        wrapper._send_impl(b"blocked")

    waited = fake_time.now - began
    assert STOP_WRITE_GRACE_S < waited <= STOP_WRITE_GRACE_S + WS_WRITE_WAIT_S + 1e-9
    assert len(fake_time.selects) == 3 and raw.sent == b""


def test_a_write_that_unblocks_within_the_grace_is_completed_after_stop(fake_time):
    hub, wrapper, raw = stopped_hub(fake_time, script=[BlockingIOError()])

    got = wrapper._send_impl(b"queued-before-stop")

    assert got == 18 and bytes(raw.sent) == b"\x82queued-before-stop"
    assert len(fake_time.selects) == 1


def test_the_grace_boundary_is_exclusive_a_wait_of_exactly_the_grace_still_writes(fake_time):
    # two 0.5 s waits = exactly STOP_WRITE_GRACE_S since stop(): `>` not `>=`
    hub, wrapper, raw = stopped_hub(fake_time, script=[BlockingIOError(), BlockingIOError()])

    got = wrapper._send_impl(b"edge-offline")

    assert got == 12 and bytes(raw.sent) == b"\x82edge-offline"
    assert fake_time.now - 100.0 == pytest.approx(STOP_WRITE_GRACE_S)


async def test_a_huge_blocked_write_cannot_hold_the_shutdown_beyond_the_grace(ws_env):
    # the broker stopped reading in the middle of a big `_rec` frame: stop() must still return soon.
    # (Real paho + the real websocket framing; the same set-up as the existing bounded-stop test.)
    p = await ws_env()
    hub, env = p.hubs[0], p.env
    peer = hub._client.peers[0]
    peer.paused = True
    env.push(batch_of(wide_rows(4000)))
    await env.drain.step()
    await asyncio.sleep(0.4)                                       # the network thread is inside the write
    assert hub.alive and not p.rec_on_wire()                       # premise: the frame is NOT complete

    began = time.monotonic()
    stopped = await asyncio.to_thread(hub.stop, 8.0)
    took = time.monotonic() - began

    assert stopped is True and not hub.alive
    assert took >= STOP_WRITE_GRACE_S - 0.05                       # the blocked write really got its grace
    assert took < STOP_WRITE_GRACE_S + WS_WRITE_WAIT_S + 1.0       # and no more (nowhere near 30 s)
