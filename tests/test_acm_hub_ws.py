# -*- coding: utf-8 -*-
"""Step 12b round 2: `AcmHub._complete_ws_writes` (edge_collector/acm_hub.py).

Why it exists: paho 1.6.1 `WebsocketWrapper._send_impl` returns 0 on a PARTIAL `send()`; `_packet_write`
has already taken the packet out of its queue and the tail stays in `_sendbuffer`, so a frame larger than
the kernel send buffer (a 4000-row ~360 KB `_rec`) was never delivered whole and never PUBACKed, and every
forced reconnect resent the very same frame. The hub replaces `_send_impl` of the client's wrapper, after
each successful connect()/reconnect(), with a loop that writes the WHOLE frame on the network thread.

  M  unit tests with a fake wrapper / fake socket / fake clock (no sleeping, no socket)
  W  the REAL paho client with its REAL WebsocketWrapper over the socketpair broker harness of
     test_acm_hub_r2.py: the client socket's SO_SNDBUF is SHRUNK so that a 360 KB frame cannot be written
     in one send(); the peer parses 64-bit frame lengths; real AcmHub + real AcmDrain on top.
Nothing opens a network connection; every thread is joined and every wait is bounded."""
import asyncio
import json
import select
import socket
import ssl
import struct
import threading
import time
import types
from collections import deque

import paho.mqtt.client as mqtt
import pytest

import edge_collector.acm_hub as acm_hub
from edge_collector.acm_hub import SHUTDOWN_FLUSH_S, WS_WRITE_STALL_S, WS_WRITE_WAIT_S, AcmHub

from test_acm_drain import REC_T, batch_of, tiny, until
from test_acm_drain_r2 import STATE_T, Paho
from test_acm_enrol import (  # noqa: F401  (autouse fixtures re-imported)
    KEY, _env, _idle_loop, anyio_backend)
from test_acm_hub_conn import CODE, URL, FakeClient, backoff, hubs, wait_for  # noqa: F401
from test_acm_hub_link import _idle_hub_run  # noqa: F401
from test_acm_hub_r2 import Peer, TaggedSock, WirePaho

pytestmark = pytest.mark.anyio

SNDBUF = 4608                 # kernel minimum territory: far below the 43520 of the reviewer's repro


# ======================================================================
# M. unit tests with a fake wrapper
# ======================================================================
class FakeSock:
    """The raw socket under the wrapper. `script` items: int = accept at most that many bytes,
    an exception instance = raise it, a callable = run it (a side effect) and use its result as one of
    the former. Once the script is empty `default` applies (None = accept everything)."""

    def __init__(self, script=(), default=None):
        self.script, self.default = deque(script), default
        self.sent = bytearray()
        self.calls = 0

    def send(self, data):
        self.calls += 1
        if self.calls > 5000:                              # a loop that never waits would spin here
            raise AssertionError("busy loop: send() called %d times" % self.calls)
        item = self.script.popleft() if self.script else self.default
        if callable(item):
            item = item()                                  # a side effect; its result = bytes accepted
        if isinstance(item, BaseException):
            raise item
        n = len(data) if item is None else min(item, len(data))
        self.sent.extend(bytes(data[:n]))
        return n


class FakeWrapper:
    OPCODE_BINARY = 2

    def __init__(self, raw):
        self._socket = raw
        self._sendbuffer = bytearray()
        self._requested_size = 0
        self.frames = []

    def _create_frame(self, opcode, data, do_masking=1):
        self.frames.append((opcode, bytes(data)))
        return b"\x82" + bytes(data)                     # one header byte + the payload

    def _send_impl(self, data):                           # paho's original (must be replaced)
        raise AssertionError("the original _send_impl must not run")


class Time:
    def __init__(self):
        self.now = 100.0

    def monotonic(self):
        return self.now


@pytest.fixture
def fake_time(monkeypatch):
    clock = Time()
    selects = []

    def fake_select(rlist, wlist, xlist, timeout):
        selects.append((list(rlist), list(wlist), timeout))
        clock.now += timeout                               # waiting costs time
        return [], [], []

    monkeypatch.setattr(acm_hub, "time", types.SimpleNamespace(
        monotonic=clock.monotonic, time=time.time, sleep=time.sleep))
    monkeypatch.setattr(acm_hub, "select", types.SimpleNamespace(select=fake_select))
    clock.selects = selects
    return clock


def patched(script=(), default=None, closing=False, stop=False):
    raw = FakeSock(script, default)
    wrapper = FakeWrapper(raw)
    client = types.SimpleNamespace(_sock=wrapper)
    hub = AcmHub(CODE, KEY, URL, client_factory=lambda **kw: client)
    hub._closing = closing
    if stop:
        hub._stop.set()
    hub._complete_ws_writes(client)
    return hub, wrapper, raw


def test_the_constants_are_pinned():
    assert (WS_WRITE_STALL_S, WS_WRITE_WAIT_S, SHUTDOWN_FLUSH_S) == (30.0, 0.5, 2.0)


def test_the_original_send_impl_is_replaced_on_the_instance_only():
    hub, wrapper, _ = patched()

    assert "_send_impl" in vars(wrapper) and wrapper._send_impl is not FakeWrapper._send_impl
    other = FakeWrapper(FakeSock())
    assert "_send_impl" not in vars(other)                  # another wrapper is untouched


def test_a_whole_frame_in_one_send_returns_the_requested_payload_size(fake_time):
    hub, wrapper, raw = patched()

    got = wrapper._send_impl(b"hello world")

    assert got == 11 and bytes(raw.sent) == b"\x82hello world" and wrapper._sendbuffer == b""
    assert wrapper.frames == [(2, b"hello world")] and fake_time.selects == []


def test_partial_sends_loop_until_the_whole_frame_is_written(fake_time):
    payload = bytes(range(200))
    hub, wrapper, raw = patched(script=[3, 5, 1, 40])

    got = wrapper._send_impl(payload)

    assert got == 200                                       # the REQUESTED size, not 0 and not len(frame)
    assert bytes(raw.sent) == b"\x82" + payload             # in order, complete, one frame built
    assert wrapper._sendbuffer == b"" and len(wrapper.frames) == 1
    assert raw.calls == 5 and fake_time.selects == []       # no waiting while the socket takes bytes


def test_a_zero_byte_send_waits_for_the_socket_instead_of_spinning(fake_time):
    hub, wrapper, raw = patched(script=[0, 0, 4])

    got = wrapper._send_impl(b"abcdefgh")

    assert got == 8 and bytes(raw.sent) == b"\x82abcdefgh"
    assert [(r, len(w), t) for r, w, t in fake_time.selects] == [([], 1, 0.5), ([], 1, 0.5)]
    assert fake_time.selects[0][1] == [raw]


@pytest.mark.parametrize("exc", [BlockingIOError(), ssl.SSLWantWriteError()],
                         ids=["BlockingIOError", "SSLWantWriteError"])
def test_would_block_waits_for_writability_and_then_completes(fake_time, exc):
    hub, wrapper, raw = patched(script=[exc, exc])

    got = wrapper._send_impl(b"payload")

    assert got == 7 and bytes(raw.sent) == b"\x82payload"
    assert fake_time.selects == [([], [raw], 0.5), ([], [raw], 0.5)]


def test_ssl_want_read_waits_for_READABILITY(fake_time):
    hub, wrapper, raw = patched(script=[ssl.SSLWantReadError()])

    got = wrapper._send_impl(b"payload")

    assert got == 7 and fake_time.selects == [([raw], [], 0.5)]


def test_a_stalled_write_raises_connection_error_after_30_s_without_a_byte(fake_time):
    hub, wrapper, raw = patched(default=BlockingIOError())
    began = fake_time.now

    with pytest.raises(ConnectionError, match="stalled"):
        wrapper._send_impl(b"x" * 100)

    waited = fake_time.now - began
    assert WS_WRITE_STALL_S < waited <= WS_WRITE_STALL_S + 0.5 + 1e-9
    assert raw.sent == b""


def test_progress_resets_the_stall_clock(fake_time):
    # 20 s blocked, one byte, 20 s blocked again, the rest: 40 s in total but never 30 s without a byte
    script = [BlockingIOError()] * 40 + [1] + [BlockingIOError()] * 40
    hub, wrapper, raw = patched(script=script)
    began = fake_time.now

    got = wrapper._send_impl(b"y" * 50)

    assert got == 50 and bytes(raw.sent) == b"\x82" + b"y" * 50
    assert fake_time.now - began == pytest.approx(40.0)


def test_a_stop_request_aborts_the_write_with_connection_aborted_error(fake_time):
    hub, wrapper, raw = patched(stop=True)

    with pytest.raises(ConnectionAbortedError):
        wrapper._send_impl(b"abc")

    assert raw.sent == b""                                   # checked BEFORE the first send


def test_a_stop_request_in_the_middle_of_a_frame_aborts_at_the_next_iteration(fake_time):
    box = []
    hub, wrapper, raw = patched(script=[2, lambda: (box[0]._stop.set(), 1)[1]])
    box.append(hub)

    with pytest.raises(ConnectionAbortedError, match="stopping"):
        wrapper._send_impl(b"0123456789")

    assert bytes(raw.sent) == b"\x820"[:1] + b"01"[:2]               # the 3 bytes accepted so far
    assert len(wrapper._sendbuffer) == 11 - 3                        # the tail is still buffered


def test_a_leftover_tail_is_finished_before_a_new_frame_is_built(fake_time):
    # after an aborted write the tail stays in `_sendbuffer` (paho's own semantics): the next call must
    # complete THAT frame first and must not append a second frame behind it
    box = []
    hub, wrapper, raw = patched(script=[2, lambda: (box[0]._stop.set(), 1)[1]])
    box.append(hub)
    with pytest.raises(ConnectionAbortedError):
        wrapper._send_impl(b"0123456789")
    hub._stop.clear()

    got = wrapper._send_impl(b"NEXT")

    assert got == 10                                          # the size of the frame it finished
    assert bytes(raw.sent) == b"\x820123456789" and len(wrapper.frames) == 1
    assert wrapper._sendbuffer == b""


def test_while_closing_a_stop_request_does_not_abort_the_write(fake_time):
    hub, wrapper, raw = patched(script=[3, 2], closing=True, stop=True)

    got = wrapper._send_impl(b"offline-state")

    assert got == 13 and bytes(raw.sent) == b"\x82offline-state"


def test_while_closing_a_stalled_write_gives_up_after_the_short_flush_limit(fake_time):
    hub, wrapper, raw = patched(default=BlockingIOError(), closing=True, stop=True)
    began = fake_time.now

    with pytest.raises(ConnectionError, match="stalled"):
        wrapper._send_impl(b"offline")

    waited = fake_time.now - began
    assert SHUTDOWN_FLUSH_S < waited <= SHUTDOWN_FLUSH_S + 0.5 + 1e-9    # NOT 30 s


def test_the_closing_flag_is_read_on_every_iteration_not_once_when_the_write_began(fake_time):
    box = []

    def stop_and_close():                                    # mid-write: the graceful close begins
        box[0]._stop.set()
        box[0]._closing = True
        return 2

    hub, wrapper, raw = patched(script=[2, stop_and_close])
    box.append(hub)

    got = wrapper._send_impl(b"0123456789")

    assert got == 10 and bytes(raw.sent) == b"\x820123456789"


@pytest.mark.parametrize("sock", [None, object(), types.SimpleNamespace(_sendbuffer=bytearray()),
                                  types.SimpleNamespace(_sendbuffer=bytearray(),
                                                        _create_frame=lambda *a: b"")],
                         ids=["none", "plain-object", "no-frame-no-socket", "no-socket"])
def test_a_client_whose_socket_is_not_a_websocket_wrapper_is_left_alone(sock):
    client = types.SimpleNamespace(_sock=sock)
    hub = AcmHub(CODE, KEY, URL, client_factory=lambda **kw: client)

    hub._complete_ws_writes(client)

    assert not hasattr(sock, "_send_impl")


def test_a_client_without_a_sock_attribute_and_the_fake_client_are_left_alone():
    hub = AcmHub(CODE, KEY, URL, client_factory=lambda **kw: FakeClient().build(**kw))

    hub._complete_ws_writes(object())
    hub._complete_ws_writes(FakeClient())


def test_start_clears_closing_and_a_graceful_stop_sets_it(hubs):
    hub, client = hubs()
    hub._closing = True

    hub.start()
    wait_for(lambda: "connect" in client.names(), what="connect()")
    assert hub._closing is False

    assert hub.stop(4.0) is True
    assert hub._closing is True


def test_the_hub_calls_it_after_every_successful_connect_and_reconnect_before_serving(hubs, backoff):
    hub, client = hubs()
    patches, serves = [], []
    real = hub._complete_ws_writes
    hub._complete_ws_writes = lambda c: (patches.append(client.names()), real(c))[1]
    client.reconnect_script.extend([OSError("down"), None])
    client.loop_script.append(lambda c: mqtt.MQTT_ERR_CONN_LOST)
    real_serve = hub._serve
    hub._serve = lambda c: (serves.append(len(patches)), real_serve(c))[1]

    hub.start()
    wait_for(lambda: len(patches) >= 2 and len(serves) >= 2, timeout=8.0,
             what="the patch after connect and after the reconnect")

    # a connect()/reconnect() that RAISES has no socket and is not patched; every served connection was
    # patched first (the n-th serve saw n patches)
    assert patches[0] == ["connect"]
    assert patches[1] == ["connect", "reconnect", "reconnect"]
    assert serves[:2] == [1, 2]


# ======================================================================
# W. the real paho client + real WebsocketWrapper over a socketpair with a tiny send buffer
# ======================================================================
class Peer64(Peer):
    """The broker side of test_acm_hub_r2 that also parses 64-bit WebSocket lengths (frames > 64 KB) and
    can stop reading (`paused`) so that the client's send buffer really fills up."""
    paused = False

    def _run(self):
        try:
            while not self._done.is_set():
                if self.paused:
                    time.sleep(0.01)
                    continue
                if not select.select([self.sock], [], [], 0.05)[0]:
                    continue
                data = self.sock.recv(65536)
                if not data:
                    return
                self._feed(data)
        except OSError:
            return

    def _feed(self, data):
        if not self.ws:
            self._feed_mqtt(data)
            return
        self._wsbuf += data
        while len(self._wsbuf) >= 2:
            size, pos = self._wsbuf[1] & 0x7F, 2
            if size == 126:
                if len(self._wsbuf) < 4:
                    return
                size, pos = struct.unpack("!H", bytes(self._wsbuf[2:4]))[0], 4
            elif size == 127:
                if len(self._wsbuf) < 10:
                    return
                size, pos = struct.unpack("!Q", bytes(self._wsbuf[2:10]))[0], 10
            masked = bool(self._wsbuf[1] & 0x80)
            if len(self._wsbuf) < pos + (4 if masked else 0) + size:
                return
            key = bytes(self._wsbuf[pos:pos + 4]) if masked else b"\0\0\0\0"
            pos += 4 if masked else 0
            payload = bytearray(self._wsbuf[pos:pos + size])
            del self._wsbuf[:pos + size]
            mask = (key * (size // 4 + 1))[:size]
            payload = (int.from_bytes(payload, "big") ^ int.from_bytes(mask, "big")).to_bytes(size, "big")
            self._feed_mqtt(bytes(payload))


class RecWrapper(mqtt.WebsocketWrapper):
    """paho's wrapper; counts the calls that reach ITS OWN `_send_impl` (the patched instance attribute
    shadows it, so after the patch this counter must stay at 0)."""
    original_calls = 0

    def _send_impl(self, data):
        RecWrapper.original_calls += 1
        return super()._send_impl(data)


class WsPaho(WirePaho):
    """WirePaho with a real WebsocketWrapper, a SHRUNK client send buffer and the 64-bit Peer."""
    sndbuf = SNDBUF

    def _create_socket_connection(self):
        mine, theirs = socket.socketpair()
        mine.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, self.sndbuf)
        theirs.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, self.sndbuf)
        theirs.setblocking(True)
        sock = TaggedSock(mine, self.slow, self.chunk)
        self.socks.append(sock)
        self.peers.append(Peer64(theirs, self.auto_ack, self.connack_rc, True))
        wrapper = object.__new__(RecWrapper)
        wrapper.connected, wrapper._ssl, wrapper._socket = True, False, sock
        wrapper._host, wrapper._port, wrapper._path = "hub.example.test", 443, "/hub/mqtt"
        wrapper._sendbuffer, wrapper._readbuffer = bytearray(), bytearray()
        wrapper._requested_size = wrapper._payload_head = wrapper._readbuffer_head = 0
        return wrapper


class WsEnv(Paho):
    def client_factory(self, **kwargs):
        client = WsPaho(**kwargs)
        client.auto_ack, client.early, client.ws = self.auto_ack, self.early, True
        self.clients.append(client)
        return client


@pytest.fixture
async def ws_env(tmp_path, monkeypatch):
    from test_acm_drain import Env
    monkeypatch.setattr(acm_hub, "LOOP_S", 0.05)
    monkeypatch.setattr(acm_hub, "backoff_delay", lambda fails, rand=None: 0.05)
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.6)
    RecWrapper.original_calls = 0
    made = []

    async def build(auto_ack=True):
        folder = tmp_path / ("w%d" % len(made))
        folder.mkdir()
        p = WsEnv(Env(folder), auto_ack, False, False)
        made.append(p)
        await p.start()
        return p

    yield build
    for p in made:
        for client in p.clients:
            for peer in client.peers:
                peer.paused = False
        await p.close()
    leaked = [t for t in threading.enumerate() if t.name in ("acm-hub", "wire-peer") and t.is_alive()]
    assert leaked == [], "a hub or wire thread was left running"


def wide_rows(n, node="N1"):
    return [{"node": node, "ch": "c1", "v": 1.5, "ts": "2026-12-14T00:00:00.000Z", "q": "ok",
             "seq": i + 1} for i in range(n)]


@pytest.mark.parametrize("nrows", [4000, 1500])
async def test_a_frame_larger_than_the_send_buffer_is_delivered_whole_and_acked_without_a_reconnect(
        ws_env, nrows):
    p = await ws_env()
    env = p.env
    rows = wide_rows(nrows)
    batch = batch_of(rows)
    assert batch[2] > (300_000 if nrows == 4000 else 100_000)      # bigger than any send buffer here
    env.push(batch)

    await env.drain.step()
    await p.settle(lambda: env.store.acm_outbox_stats()["rows"] == 0, timeout=10.0,
                   what="the big _rec to be delivered and PUBACKed")

    wire = p.rec_on_wire()
    assert len(wire) == 1 and wire[0][3] is False                  # ONE frame, never resent
    assert wire[0][2] == batch[0].encode("utf-8")                  # byte-for-byte complete
    assert json.loads(wire[0][2]) == rows
    assert p.hub.reconnect_requests == [] and p.hub.epoch == 1     # 0 forced reconnects, 0 reconnects
    assert env.view()["sent_rows"] == nrows and env.view()["forced_reconnects"] == 0
    assert env.view()["error"] == ""
    assert RecWrapper.original_calls == 0                          # paho's own _send_impl never ran
    assert len(p.clients[0].socks) == 1                            # one connection for the whole test
    sizes = {s._raw.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF) for s in p.clients[0].socks}
    assert max(sizes) < 100_000                                    # the send buffer really was tiny


async def test_several_big_messages_in_a_row_all_arrive_complete_in_order(ws_env):
    p = await ws_env()
    env = p.env
    for n, node in ((3000, "A1"), (3000, "B2"), (3000, "C3")):
        env.push(batch_of(wide_rows(n, node)))

    await p.settle(lambda: env.store.acm_outbox_stats()["rows"] == 0, timeout=30.0,
                   what="three big messages")

    wire = p.rec_on_wire()
    assert [json.loads(w[2])[0]["node"] for w in wire] == ["A1", "B2", "C3"]
    assert all(len(json.loads(w[2])) == 3000 for w in wire) and len({w[4] for w in wire}) == 3
    assert p.hub.reconnect_requests == [] and env.view()["sent_rows"] == 9000


async def test_every_packet_goes_through_the_patched_write_from_the_very_first_connect(ws_env):
    # IF-PREMISE: nothing (CONNECT, SUBSCRIBE, the first publish) is written through paho's own
    # `_send_impl` before the patch is installed.
    p = await ws_env()
    client = p.hubs[0]._client
    p.hubs[0].publish("acm/line_01/N1/_state", b"online", retain=True, dedupe=True)
    await until(lambda: [x for x in client.peers[0].publishes() if x[0] == "acm/line_01/N1/_state"],
                what="a small publish on the wire")

    kinds = client.peers[0].kinds()
    assert 1 in kinds and 8 in kinds and 3 in kinds                # CONNECT, SUBSCRIBE, PUBLISH seen
    assert RecWrapper.original_calls == 0
    assert "_send_impl" in vars(client._sock)


async def test_the_write_is_patched_again_on_every_reconnect_for_the_new_wrapper(ws_env):
    p = await ws_env()
    hub = p.hubs[0]
    client = hub._client
    first = client._sock
    assert "_send_impl" in vars(first)

    hub.request_reconnect()
    await until(lambda: hub.epoch == 2 and hub.connected, timeout=6.0, what="the reconnect")
    second = client._sock

    assert second is not first and "_send_impl" in vars(second)
    assert second._send_impl is not first._send_impl
    p.env.push(batch_of(wide_rows(2500)))                          # a big frame on the NEW wrapper
    await p.env.drain.step()
    await p.settle(lambda: p.env.store.acm_outbox_stats()["rows"] == 0, timeout=10.0,
                   what="the big message over the second connection")
    assert RecWrapper.original_calls == 0 and len(client.peers) == 2
    assert len([w for w in p.rec_on_wire() if w[0] == 1]) == 1


async def test_stop_returns_true_and_the_retained_offline_still_arrives_with_a_big_rec_unacked(ws_env):
    # regression guard of the first version of the patch: "abort when stop is set" also killed the write
    # of the retained `offline` that a graceful stop pushes (the `_closing` flag fixes it)
    p = await ws_env(auto_ack=False)                              # the broker never PUBACKs
    hub, env = p.hubs[0], p.env
    peer = hub._client.peers[0]
    env.push(batch_of(wide_rows(4000)))
    await env.drain.step()
    await until(lambda: p.rec_on_wire(), timeout=10.0, what="the whole big _rec on the wire")
    assert env.drain.view()["inflight_rows"] == 4000 and hub.alive

    stopped = await asyncio.to_thread(hub.stop, 8.0)

    assert stopped is True and not hub.alive and hub._closing is True
    states = [x for x in peer.publishes() if x[0] == STATE_T]
    assert [(s[1], s[2], s[3]) for s in states] == [(b"online", 1, True), (b"offline", 1, True)]
    kinds = peer.kinds()
    assert kinds[-1] == 14 and max(i for i, k in enumerate(kinds) if k == 3) < kinds.index(14)
    wire = p.rec_on_wire()
    assert len(wire) == 1 and len(json.loads(wire[0][2])) == 4000      # the big frame was whole


async def test_stop_is_bounded_when_the_broker_stopped_reading_in_the_middle_of_a_big_write(ws_env):
    p = await ws_env()
    hub, env = p.hubs[0], p.env
    peer = hub._client.peers[0]
    peer.paused = True                                             # the broker stops reading
    env.push(batch_of(wide_rows(4000)))
    await env.drain.step()
    await asyncio.sleep(0.4)                                       # the network thread is inside the write
    assert hub.alive and not p.rec_on_wire()                       # not complete on the wire

    began = time.monotonic()
    stopped = await asyncio.to_thread(hub.stop, 8.0)
    took = time.monotonic() - began

    assert stopped is True and not hub.alive
    assert took < 6.0                                              # aborted / short limit, not 30 s
