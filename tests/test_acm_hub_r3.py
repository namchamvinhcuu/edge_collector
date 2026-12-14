# -*- coding: utf-8 -*-
"""Round-3 regression tests of step 12a (profile acm, hub connection layer): one group per minor
finding of the round-2 review (A..E) plus the gating split of `HubLink.tick` (F).

  A  a stop that arrives while `_connected` is already False but paho's socket is still open
     (forced reconnect / exception out of loop(), stop during the backoff) closes the socket
     WITHOUT a DISCONNECT, so the broker fires the will `offline`; the normal path (connected)
     still publishes the retained QoS1 `_state offline` first and then sends DISCONNECT;
  B  `_graceful_close` checks `info.rc` before waiting (a full paho queue returns QUEUE_SIZE and
     `is_published()` would raise) and always tries `disconnect()` (a `finally`);
  C  a transient (non-ValueError) failure to build/start the hub is retried after DEAD_COOLDOWN_S,
     a ValueError (permanently invalid input) never is;
  D  `AcmHub.start()` on the same instance clears the four tracking tables of the old client;
  E  `HubLink.stop()` records `_lingering` BEFORE awaiting the hub's stop, so a cancelled task still
     remembers a stuck hub;
  F  `_restart_after` blocks only REBUILDING a hub, `_present_after` blocks only the presentation:
     a revoked / changed target still stops the old hub on the next tick.

A and B use the real wire harness of test_acm_hub_r2.py (the REAL paho 1.6.1 `Client` over a
socketpair with a broker-side parser) plus scripted fake clients for the narrow branches. Nothing
here opens a network connection; every thread is joined and every wait is bounded."""
import asyncio
import logging
import socket
import threading
import time

import paho.mqtt.client as mqtt
import pytest

import edge_collector.acm_hub as acm_hub
from edge_collector.acm_hub import BUSY, DUP, FULL, SENT
from edge_collector.acm_hub_link import DEAD_COOLDOWN_S, NODES_RETRY_S

from test_acm_enrol import (  # noqa: F401  (shared fakes; the autouse fixtures are re-imported)
    KEY, _env, _idle_loop, anyio_backend)
from test_acm_hub_conn import (  # noqa: F401  (shared fakes / fixtures)
    CODE, FakeClient, URL, backoff, connack, hubs, running, wait_for)
from test_acm_hub_link import (  # noqa: F401  (shared fakes / fixtures)
    Factory, FakeHub, StubNodes, _idle_hub_run, node, rig)
from test_acm_hub_r2 import STATE_T, ReadyNodes, wire  # noqa: F401

URL2 = URL.replace("hub.", "hub2.")
NODE_T = "acm/line_01/N1/_state"
REC_T = "acm/line_01/_rec"


def hub_warnings(caplog):
    """WARNING+ records of the hub's own logger (the backoff warning of `_fail` excluded)."""
    return [r for r in caplog.records
            if r.name == "edge.acm.hub" and r.levelno >= logging.WARNING
            and "thử lại sau" not in r.getMessage()]


@pytest.fixture
def slow_backoff(monkeypatch):
    """A forced reconnect / lost connection leaves the network thread in a LONG backoff wait (what
    the stop must interrupt) and a short loop tick so the flag is seen at once."""
    monkeypatch.setattr(acm_hub, "LOOP_S", 0.05)
    monkeypatch.setattr(acm_hub, "backoff_delay", lambda fails, rand=None: 30.0)


# ======================================================================
# A. stop while `_connected` is False but the socket is still open
# ======================================================================
def test_a_forced_reconnect_then_stop_closes_the_socket_without_a_disconnect_packet(
        wire, slow_backoff, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client, peer = wire()
    hub.request_reconnect()
    wait_for(lambda: hub.status()["reconnects"] >= 1 and not hub.connected,
             what="the forced reconnect to reach its backoff")
    assert client.socket() is not None                  # premise: paho still holds the old socket

    began = time.monotonic()
    assert hub.stop(6.0) is True
    elapsed = time.monotonic() - began
    peer.thread.join(3.0)

    assert not peer.thread.is_alive()                   # the broker saw the abrupt EOF ...
    assert 14 not in peer.kinds()                       # ... and NO DISCONNECT (so it fires the will)
    assert [p[1] for p in peer.publishes() if p[0] == STATE_T] == [b"online"]   # no offline from us
    assert client.socket() is None and not hub.alive
    assert hub.connected is False and hub.status()["state"] == "stopped"
    assert elapsed < 2.0                                # the 30 s backoff was cut short by stop()
    assert hub_warnings(caplog) == []


def test_a_stop_while_connected_still_publishes_offline_first_and_then_disconnects(wire):
    hub, client, peer = wire()

    assert hub.stop(6.0) is True
    peer.thread.join(3.0)

    states = [(p[1], p[2], p[3]) for p in peer.publishes() if p[0] == STATE_T]
    assert states == [(b"online", 1, True), (b"offline", 1, True)]
    kinds = peer.kinds()
    assert kinds[-1] == 14 and max(i for i, k in enumerate(kinds) if k == 3) < kinds.index(14)


def test_a_stop_after_paho_itself_closed_the_socket_takes_the_plain_disconnect_path(
        wire, slow_backoff, caplog):
    # premise of the fix: when the connection was lost, paho closes its own socket and socket() is
    # None; the normal path runs (disconnect() answers NO_CONN) and is harmless
    caplog.set_level(logging.DEBUG)
    hub, client, peer = wire()
    peer.sock.shutdown(socket.SHUT_RDWR)                 # the broker drops the connection
    wait_for(lambda: hub.status()["reconnects"] >= 1 and not hub.connected,
             what="the lost connection to reach its backoff")
    assert client.socket() is None                       # paho closed it itself

    assert hub.stop(6.0) is True

    assert not hub.alive and hub.status()["state"] == "stopped"
    assert hub_warnings(caplog) == []


class SockClient(FakeClient):
    """A FakeClient that, like paho, exposes `socket()` and the private `_sock_close()`."""

    def __init__(self, open_socket):
        super().__init__()
        self.sock = object() if open_socket else None

    def socket(self):
        return self.sock

    def _sock_close(self):
        self._rec("_sock_close")
        self.sock = None


class NoCloser(FakeClient):
    """Has `socket()` (open) but not the private `_sock_close` (another paho version)."""

    def socket(self):
        return object()


@pytest.mark.parametrize("make,expect", [
    (lambda: SockClient(True), "closed-without-disconnect"),
    (lambda: SockClient(False), "disconnect"),
    (lambda: NoCloser(), "disconnect"),
    (lambda: FakeClient(), "disconnect"),                  # no socket() at all: the old path
], ids=["open-socket", "socket-already-closed", "no-_sock_close", "no-socket-attribute"])
def test_a_the_graceful_close_branch_by_client_capabilities(hubs, backoff, caplog, make, expect):
    caplog.set_level(logging.DEBUG)
    client = make()
    backoff.delay = 30.0
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)
    client.published.clear()
    hub.request_reconnect()
    wait_for(lambda: hub.status()["reconnects"] >= 1 and not hub.connected, what="the backoff")

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert hub_warnings(caplog) == []                      # nothing was swallowed on the way
    assert client.published == []                          # `_connected` was False: no offline
    if expect == "closed-without-disconnect":
        assert names.count("_sock_close") == 1 and "disconnect" not in names
    else:
        assert "disconnect" in names and "_sock_close" not in names


# ======================================================================
# B. `_graceful_close` while connected: rc check before waiting; when `offline` could NOT be queued
#    (queue full / publish raised / the wait raised) the socket is closed WITHOUT a DISCONNECT so the
#    broker fires the will (round 4); offline queued: offline -> (acked or not) -> DISCONNECT
# ======================================================================
def test_b_a_full_paho_queue_at_stop_closes_abruptly_without_disconnect(wire, caplog):
    # round 4 (review r3 F): a clean DISCONNECT would discard the will and leave the retained edge
    # `_state` = online for ever; the refused `offline` is replaced by the broker's will
    # (reviewer probe /tmp/acm-step12a-r2-probe1.py full: DISCONNECT seen False)
    caplog.set_level(logging.DEBUG)
    hub, client, peer = wire(max_inflight=2, auto_ack=False)      # queue cap 102, nothing acked
    results = []
    for i in range(130):
        results.append(hub.publish("acm/line_01/n%03d/_state" % i, b"x", retain=True)[0])
        if results[-1] == FULL:
            break
    assert results[-1] == FULL                                     # premise: the queue is full
    wait_for(lambda: len(client._out_messages) >= 102, what="the queue at its cap")

    began = time.monotonic()
    assert hub.stop(6.0) is True
    elapsed = time.monotonic() - began
    peer.thread.join(3.0)

    assert peer.kinds().count(14) == 0                             # NO DISCONNECT (the will must fire)
    assert not peer.thread.is_alive()                              # the broker saw the abrupt EOF
    assert b"offline" not in [p[1] for p in peer.publishes()]     # the refused offline never queued
    assert [p[1] for p in peer.publishes() if p[0] == STATE_T] == [b"online"]
    assert client.socket() is None and not hub.alive
    assert elapsed < 1.5                                           # no flush wait for a refused publish
    assert hub_warnings(caplog) == []                              # and no ValueError swallowed


def test_b_a_publish_that_raises_on_the_real_wire_also_closes_abruptly(wire, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client, peer = wire()
    real_publish = client.publish

    def refusing(topic, payload=None, qos=0, retain=False):
        if topic == STATE_T and payload == b"offline":
            raise RuntimeError("boom")
        return real_publish(topic, payload, qos, retain)
    client.publish = refusing

    assert hub.stop(6.0) is True
    peer.thread.join(3.0)

    assert 14 not in peer.kinds() and not peer.thread.is_alive()
    assert [p[1] for p in peer.publishes() if p[0] == STATE_T] == [b"online"]
    warned = hub_warnings(caplog)
    assert len(warned) == 1 and "đẩy offline khi dừng lỗi" in warned[0].getMessage()


class QueueFullInfo:
    """What paho 1.6.1 returns for a refused publish: rc=QUEUE_SIZE, is_published() raises."""
    rc, mid = mqtt.MQTT_ERR_QUEUE_SIZE, 0

    def is_published(self):
        raise ValueError("Message is not queued due to ERR_QUEUE_SIZE")


def _connected_sock_client(hubs, open_socket=True, cls=None):
    client = (cls or SockClient)(open_socket)
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)
    client.published.clear()
    return hub, client


def test_b_a_refused_offline_publish_is_not_waited_for_and_the_socket_is_dropped(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs)
    client.publish = lambda *a, **k: (client._rec("publish"), QueueFullInfo())[1]

    began = time.monotonic()
    assert hub.stop(5.0) is True

    names = client.all_names()
    assert time.monotonic() - began < 1.0
    assert names.count("_sock_close") == 1 and "disconnect" not in names
    assert hub_warnings(caplog) == []


def test_b_a_rc_error_without_a_raising_info_does_not_burn_the_flush_window(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs)
    client.auto_published = False                                   # is_published() stays False
    client.publish_rc.append(mqtt.MQTT_ERR_QUEUE_SIZE)              # the offline publish is refused

    began = time.monotonic()
    assert hub.stop(5.0) is True

    assert time.monotonic() - began < 1.0                           # not the 2 s window
    names = client.all_names()
    assert names.count("_sock_close") == 1 and "disconnect" not in names
    assert hub_warnings(caplog) == []


def test_b_a_refused_offline_without_sock_close_falls_back_to_disconnect(hubs, caplog):
    # another paho version (no private `_sock_close`): the old path, a clean disconnect()
    caplog.set_level(logging.DEBUG)
    client = FakeClient()
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)
    client.publish = lambda *a, **k: (client._rec("publish"), QueueFullInfo())[1]

    assert hub.stop(5.0) is True

    assert "disconnect" in client.all_names()
    assert hub_warnings(caplog) == []


def test_b_a_publish_that_raises_drops_the_socket_without_disconnect_and_warns_once(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs)
    client.publish_exc = RuntimeError("boom")

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert names.count("_sock_close") == 1 and "disconnect" not in names
    warned = hub_warnings(caplog)
    assert len(warned) == 1 and "đẩy offline khi dừng lỗi" in warned[0].getMessage()
    assert hub.status()["state"] == "stopped" and not hub.alive


def test_b_a_publish_that_raises_without_sock_close_still_gets_a_disconnect(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    client = FakeClient()
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)
    client.publish_exc = RuntimeError("boom")

    assert hub.stop(5.0) is True

    assert "disconnect" in client.all_names()
    assert len(hub_warnings(caplog)) == 1


def test_b_an_exception_out_of_loop_during_the_offline_wait_drops_the_socket(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs)
    client.auto_published = False                                   # forces the wait loop to run
    real_loop = client.loop

    def loop(timeout=1.0):
        if hub._stop.is_set():                                      # only the graceful close's calls
            client._rec("loop")
            raise OSError("select failed")
        return real_loop(timeout)
    client.loop = loop

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert ("acm/line_01/_state", b"offline", 1, True) in client.published    # it WAS queued
    assert names.count("_sock_close") == 1 and "disconnect" not in names
    warned = hub_warnings(caplog)
    assert len(warned) == 1 and "đẩy offline khi dừng lỗi" in warned[0].getMessage()


class BrokenCloser(SockClient):
    """`_sock_close()` itself fails (the socket is half gone)."""

    def _sock_close(self):
        self._rec("_sock_close")
        raise OSError("bad fd")


def test_b_a_failing_sock_close_falls_back_to_disconnect_with_one_warning(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs, cls=BrokenCloser)
    client.publish = lambda *a, **k: (client._rec("publish"), QueueFullInfo())[1]

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert names.count("_sock_close") == 1 and "disconnect" in names
    warned = hub_warnings(caplog)
    assert len(warned) == 1 and "đóng socket lỗi" in warned[0].getMessage()
    assert hub.status()["state"] == "stopped" and not hub.alive


def test_b_a_socket_probe_that_raises_when_not_connected_is_not_a_reason_to_drop(hubs, backoff,
                                                                                 caplog):
    # not connected: only an OPEN socket (a successful probe) is dropped; a probe that raises is
    # logged and the old clean path runs
    caplog.set_level(logging.DEBUG)
    backoff.delay = 30.0

    class Probe(SockClient):
        def socket(self):
            if hub._stop.is_set():
                raise RuntimeError("probe failed")
            return self.sock
    client = Probe(True)
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)
    client.published.clear()
    hub.request_reconnect()
    wait_for(lambda: hub.status()["reconnects"] >= 1 and not hub.connected, what="the backoff")

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert "disconnect" in names and "_sock_close" not in names
    assert len(hub_warnings(caplog)) == 1


def test_b_offline_queued_and_acked_is_followed_by_a_plain_disconnect(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = _connected_sock_client(hubs)                     # publish() is acked at once

    assert hub.stop(5.0) is True

    names = client.all_names()
    assert client.published == [("acm/line_01/_state", b"offline", 1, True)]
    assert names.index("publish") < names.index("disconnect") and "_sock_close" not in names
    assert hub_warnings(caplog) == []


def test_b_offline_queued_but_never_acked_within_the_window_is_still_followed_by_disconnect(
        wire, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.4)
    hub, client, peer = wire(auto_ack=False)

    began = time.monotonic()
    assert hub.stop(6.0) is True
    elapsed = time.monotonic() - began
    peer.thread.join(3.0)

    kinds = peer.kinds()
    assert [p[1] for p in peer.publishes() if p[0] == STATE_T] == [b"online", b"offline"]
    assert kinds[-1] == 14 and kinds.index(14) > max(i for i, k in enumerate(kinds) if k == 3)
    assert 0.35 <= elapsed < 3.0                                   # it waited for the window only
    assert hub_warnings(caplog) == []


@pytest.mark.parametrize("error", [OSError("socket gone"), RuntimeError("paho state")],
                         ids=["OSError", "RuntimeError"])
def test_b_a_failing_disconnect_is_logged_on_its_own_and_the_hub_still_stops(hubs, caplog, error):
    caplog.set_level(logging.DEBUG)
    client = FakeClient()
    hub, _ = running(hubs, client=client)
    client.deliver_connack(0)

    def boom():
        client._rec("disconnect")
        raise error
    client.disconnect = boom

    assert hub.stop(5.0) is True

    warned = hub_warnings(caplog)
    assert len(warned) == 1 and "đóng kết nối lỗi" in warned[0].getMessage()
    assert hub.status()["state"] == "stopped" and not hub.alive and hub.connected is False


# ======================================================================
# C. a transient start failure is retried after the cooldown; a ValueError never is
# ======================================================================
@pytest.mark.anyio
@pytest.mark.parametrize("where", ["factory", "start"])
async def test_c_a_transient_failure_is_retried_after_the_cooldown_and_the_error_is_cleared(
        rig, caplog, monkeypatch, where):
    caplog.set_level(logging.DEBUG)
    r = rig()
    failing = {"on": True}
    if where == "factory":
        r.factory.error = RuntimeError("cannot read /srv/secret/ca.pem")
    else:
        def start(self):
            if failing["on"]:
                raise RuntimeError("can't start new thread")
            self._started = self.thread_running = True
        monkeypatch.setattr(FakeHub, "start", start)
    began = r.clock.t

    for _ in range(3):
        await r.link.tick()

    assert len(r.factory.calls) == 1 and r.link.hub is None and r.link.error == "RuntimeError"
    r.clock.t = began + DEAD_COOLDOWN_S - 0.1
    await r.link.tick()
    assert len(r.factory.calls) == 1                         # inside the cooldown: no retry
    r.clock.t = began + DEAD_COOLDOWN_S
    await r.link.tick()
    assert len(r.factory.calls) == 2 and r.link.hub is None  # retried exactly after it, failed again
    assert len([rec for rec in caplog.records if rec.exc_info]) == 1     # same class: no new traceback
    r.clock.t = began + DEAD_COOLDOWN_S + DEAD_COOLDOWN_S - 0.1
    await r.link.tick()
    assert len(r.factory.calls) == 2                         # the failed retry starts a new cooldown

    r.factory.error = None
    failing["on"] = False
    r.clock.t = began + 2 * DEAD_COOLDOWN_S
    await r.link.tick()

    assert len(r.factory.calls) == 3 and r.link.hub is r.factory.hub and r.link.hub.alive
    assert r.link.error == ""                                # cleared by the successful retry
    assert "secret" not in r.link.error


@pytest.mark.anyio
async def test_c_a_value_error_is_never_retried_however_long_we_wait(rig):
    r = rig(factory=Factory(error=ValueError("hub url is not a valid wss:// url")))
    began = r.clock.t

    for step in range(6):
        r.clock.t = began + step * 10 * DEAD_COOLDOWN_S
        await r.link.tick()

    assert len(r.factory.calls) == 1
    assert r.link.hub is None and r.link.error == "hub url is not a valid wss:// url"
    r.target = (CODE, URL2)                                   # only a new target is tried again
    await r.link.tick()
    assert len(r.factory.calls) == 2


@pytest.mark.anyio
async def test_c_a_value_error_from_hub_start_is_not_retried_either(rig, monkeypatch):
    def start(self):
        raise ValueError("invalid edge code")
    monkeypatch.setattr(FakeHub, "start", start)
    r = rig()
    began = r.clock.t

    for step in range(5):
        r.clock.t = began + step * 100.0
        await r.link.tick()

    assert len(r.factory.calls) == 1 and r.link.error == "invalid edge code"


# ======================================================================
# D. start() on the same instance forgets the old client's bookkeeping
# ======================================================================
def _first_session(hubs):
    client = FakeClient()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="first connection")
    return hub, client


def _restart(hub, client):
    """Stop, then start again: a fresh paho client numbers its mids from 1 again."""
    assert hub.stop(5.0) is True and hub.alive is False
    client.loop_script.append(connack(0))
    client.published.clear()
    client.next_mid = 1
    hub.start()
    wait_for(lambda: hub.connected, what="second connection")


def test_d_a_payload_queued_before_the_stop_is_sent_not_dup_on_the_fresh_client(wire, monkeypatch):
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.3)
    hub, client, peer = wire(auto_ack=False)                    # nothing is ever acked
    assert hub.publish(NODE_T, b"online", retain=True, dedupe=True)[0] == SENT
    assert hub.publish(NODE_T, b"online", retain=True, dedupe=True)[0] == DUP    # premise
    assert hub.stop(6.0) is True
    peer.close()

    hub.start()
    fresh = hub._client
    assert fresh is not client
    wait_for(lambda: hub.connected, what="the fresh connection")
    wait_for(lambda: [p for p in fresh.peers[0].publishes() if p[0] == STATE_T],
             what="the connection's own retained online on the fresh wire")
    status, _ = hub.publish(NODE_T, b"online", retain=True, dedupe=True)
    wait_for(lambda: [p for p in fresh.peers[0].publishes() if p[0] == NODE_T],
             what="the payload on the fresh wire")

    assert status == SENT
    assert hub.rec_in_flight is False


def test_d_the_fake_view_of_the_same_thing_copies_table(hubs):
    hub, client = _first_session(hubs)
    assert hub.publish(NODE_T, b"online", retain=True, dedupe=True)[0] == SENT
    assert hub.publish(NODE_T, b"online", retain=True, dedupe=True)[0] == DUP

    _restart(hub, client)

    assert (STATE_T, b"online", 1, True) in client.published     # the new `online` was not DUP'd
    assert hub.publish(NODE_T, b"online", retain=True, dedupe=True)[0] == SENT


def test_d_a_pending_rec_slot_is_free_on_the_fresh_client(hubs):
    hub, client = _first_session(hubs)
    assert hub.publish(REC_T, b"{}", kind="rec")[0] == SENT
    assert hub.rec_in_flight is True and hub.publish(REC_T, b"{}", kind="rec")[0] == BUSY

    _restart(hub, client)

    assert hub.rec_in_flight is False
    assert hub.publish(REC_T, b"{}", kind="rec")[0] == SENT


def test_d_a_stale_mid_of_the_old_client_cannot_swallow_an_early_ack_of_the_new_one(hubs):
    hub, client = _first_session(hubs)
    old = hub.publish(NODE_T, b"online", retain=True, dedupe=True)
    assert old[0] == SENT and old[1] == 2                     # mid 1 was the connection's `online`

    _restart(hub, client)                                     # the fresh client: `online` is mid 1 again
    client.on_publish_hook = lambda c, mid: c.ack(mid)        # the PUBACK arrives inside publish()
    first = hub.publish(NODE_T, b"online", retain=True, dedupe=True)
    second = hub.publish(NODE_T, b"online", retain=True, dedupe=True)

    # mid 2 is acked before publish() recorded it: nothing may stay queued under that mid. With the
    # old table the ack was consumed as the OLD message's and the copy stayed "queued" forever
    assert first == (SENT, 2) and second[0] == SENT


def test_d_a_stale_early_ack_does_not_swallow_the_first_publish_of_the_new_client(hubs):
    hub, client = _first_session(hubs)
    client.ack(7)                                             # an ack for a mid nobody recorded

    _restart(hub, client)
    client.next_mid = 7
    first = hub.publish(NODE_T, b"online", retain=True, dedupe=True)
    second = hub.publish(NODE_T, b"online", retain=True, dedupe=True)

    # the stale early ack of mid 7 would make the first publish look already acked: not recorded,
    # so the identical second publish would be sent again instead of answering DUP
    assert first == (SENT, 7) and second == (DUP, 7)


# ======================================================================
# E. HubLink.stop() cancelled while the hub's stop() blocks
# ======================================================================
@pytest.mark.anyio
async def test_e_a_cancelled_stop_still_remembers_the_stuck_hub_and_blocks_a_second_one(rig):
    r = rig()
    old = await r.up()
    entered, release = threading.Event(), threading.Event()

    def blocking_stop(timeout=0.0):
        old.stop_threads.append(threading.get_ident())
        entered.set()
        release.wait(8.0)
        old.thread_running = False
        return True

    old.stop = blocking_stop
    task = asyncio.create_task(r.link.stop())
    try:
        for _ in range(500):
            if entered.is_set():
                break
            await asyncio.sleep(0.01)
        assert entered.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert r.link._lingering is old and r.link.hub is None
        await r.link.tick()                                   # the edge is still active: wants a hub
        await r.link.tick()
        assert len(r.factory.calls) == 1 and r.link.hub is None       # no 2nd hub, same client id
        assert r.link.error == "previous hub connection is still closing"
    finally:
        release.set()

    for _ in range(500):
        if not old.alive:
            break
        await asyncio.sleep(0.01)
    assert not old.alive
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub is r.factory.hub and r.link.hub is not old
    assert r.link._lingering is None and r.link.error == ""


@pytest.mark.anyio
async def test_e_a_stop_that_completes_clears_the_lingering_mark(rig):
    r = rig()
    old = await r.up()

    await r.link.stop()

    assert old.stop_threads and r.link._lingering is None


# ======================================================================
# F. gating split: `_restart_after` (rebuild only) vs `_present_after` (presentation only)
# ======================================================================
@pytest.mark.anyio
async def test_f_a_revoke_during_the_hub_nodes_wait_stops_the_hub_on_the_next_tick(rig):
    nodes = ReadyNodes(node("n1"))
    nodes.ready = False
    r = rig(nodes=nodes)
    hub = await r.up()
    await r.link.tick()                                       # hub_nodes() None: 5 s presentation wait
    assert nodes.calls == 1 and hub.stop_threads == []

    r.target = None                                           # revoked, no time passed
    await r.link.tick()

    assert r.link.hub is None and hub.stop_threads            # stopped NOW, not after the 5 s
    assert r.link.view()["state"] == "off" and nodes.calls == 1


@pytest.mark.anyio
async def test_f_a_target_change_during_the_hub_nodes_wait_is_acted_on_at_once(rig):
    nodes = ReadyNodes(node("n1"))
    nodes.ready = False
    r = rig(nodes=nodes)
    old = await r.up()
    began = r.clock.t
    await r.link.tick()
    assert nodes.calls == 1

    r.target = (CODE, URL2)
    await r.link.tick()                                       # no time passed

    assert old.stop_threads and len(r.factory.calls) == 2 and r.link.hub.url == URL2
    new = r.factory.hub
    new.connected = True
    r.clock.t = began + NODES_RETRY_S - 0.1
    await r.link.tick()
    assert nodes.calls == 1                                   # presentation still waits ...
    r.clock.t = began + NODES_RETRY_S
    await r.link.tick()
    assert nodes.calls == 2                                   # ... and resumes exactly at +5 s


@pytest.mark.anyio
async def test_f_a_target_change_during_the_dead_thread_cooldown_does_not_rebuild_early(rig):
    r = rig()
    dead = await r.up()
    began = r.clock.t
    dead.die()
    await r.link.tick()
    assert r.link.hub is None and r.link.error == "hub thread died"

    r.target = (CODE, URL2)
    for offset in (0.0, 1.0, DEAD_COOLDOWN_S - 0.1):
        r.clock.t = began + offset
        await r.link.tick()
        assert len(r.factory.calls) == 1 and r.link.hub is None
    r.clock.t = began + DEAD_COOLDOWN_S
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub.url == URL2


@pytest.mark.anyio
async def test_f_a_lost_target_during_the_cooldown_leaves_no_hub(rig):
    r = rig()
    dead = await r.up()
    began = r.clock.t
    dead.die()
    await r.link.tick()

    r.target = None
    for offset in (1.0, DEAD_COOLDOWN_S + 1.0, 10 * DEAD_COOLDOWN_S):
        r.clock.t = began + offset
        await r.link.tick()
        assert r.link.hub is None and len(r.factory.calls) == 1    # nothing is rebuilt for no target

    r.target = (CODE, URL)                                    # the cooldown is long over: at once
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub is r.factory.hub


@pytest.mark.anyio
async def test_f_a_hub_built_after_a_failed_start_is_stopped_on_revoke_during_the_nodes_wait(rig):
    # `_restart_after` (set by the earlier failure) and a fresh `_present_after` are both non-zero
    nodes = ReadyNodes(node("n1"))
    r = rig(factory=Factory(error=RuntimeError("x")), nodes=nodes)
    began = r.clock.t
    await r.link.tick()
    r.factory.error = None
    r.clock.t = began + DEAD_COOLDOWN_S
    hub = await r.up()
    nodes.ready = False
    await r.link.tick()                                       # present wait armed
    r.target = None

    await r.link.tick()

    assert r.link.hub is None and hub.stop_threads
