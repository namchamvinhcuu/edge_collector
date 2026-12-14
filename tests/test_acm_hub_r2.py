# -*- coding: utf-8 -*-
"""Round-2 regression tests of step 12a (profile acm, hub connection layer): one test group per
finding of the round-1 review (F1..F9) plus the `AcmUplink(hub_factory=...)` seam.

  F1  the network thread is the ONLY writer of the paho socket (`client._thread` is set like
      `loop_start()` does) - proven with the REAL paho 1.6.1 `Client` over a socketpair "wire";
  F2  a clean stop publishes the retained QoS1 `_state offline` BEFORE `disconnect()`;
  F3  `_claim` dedupe is per node (dedupe_key), retained `_state` still compares with the latest;
  F4  liveness changes survive a refused publish; newest wins;
  F5  a stuck old thread blocks a second hub with the same client id; start() after stop() works;
  F6  HubLink.stop() resets the target; a dead hub thread is detected, logged once, rebuilt later;
  F7  `reconnect_on_failure=False` and the queue cap reach the client;
  F8  STABLE_S is judged per connection (a CONNACK was received on THIS connection);
  F9  `hub_nodes()` None -> HubLink waits; a start failure / one bad node cannot stop the rest.

The "wire" (section 1) is the real paho client whose only replaced piece is the socket creation: a
`socket.socketpair()` end, wrapped so that the thread of every `send()` is recorded, and a reader
thread on the other end that parses the MQTT packets, answers CONNACK/PUBACK and keeps them for the
asserts. Nothing here opens a network connection. Every thread is joined, every wait is bounded."""
import asyncio
import json
import logging
import select
import socket
import struct
import threading
import time
from collections import Counter

import paho.mqtt.client as mqtt
import pytest

import edge_collector.acm_hub as acm_hub
from edge_collector.acm_hub import (
    BUSY, DUP, ERROR, FULL, OFFLINE, SENT, STATUS_ERROR, AcmHub, claim_payload)
from edge_collector.acm_hub_link import DEAD_COOLDOWN_S, NODES_RETRY_S

from test_acm_enrol import (  # noqa: F401  (shared fakes; the autouse fixtures are re-imported)
    ACT, HUB, KEY, PEND, _env, _idle_loop, anyio_backend)
from test_acm_hub_conn import (  # noqa: F401  (shared fakes / fixtures)
    CODE, FakeClient, URL, connack, hubs, lost, real_hub, wait_for)
from test_acm_hub_link import (  # noqa: F401  (shared fakes / fixtures)
    Factory, FakeHub, StubNodes, _idle_hub_run, node, rig, world)

CLAIM_T = "acm/line_01/_claim"
STATE_T = "acm/line_01/_state"


# ======================================================================
# the wire: REAL paho client + a socketpair + a broker-side parser
# ======================================================================
class TaggedSock:
    """Client end of the socketpair. Records the thread of every `send()`; `slow`/`chunk` widen the
    race window the way a real SSL write does (it releases the GIL, it can write partially)."""

    def __init__(self, raw, slow=0.0, chunk=0):
        self._raw, self._slow, self._chunk = raw, slow, chunk
        self.writers = []

    def send(self, data):
        self.writers.append(threading.current_thread())
        if self._slow:
            time.sleep(self._slow)
        if self._chunk:
            data = data[:self._chunk]
        return self._raw.send(data)

    def __getattr__(self, name):                       # fileno, recv, setblocking, close, ...
        return getattr(self._raw, name)


class Peer:
    """The broker side: parses the byte stream into MQTT packets, answers CONNECT with a CONNACK
    (`connack_rc`) and, when `auto_ack`, every QoS1 PUBLISH with a PUBACK."""

    def __init__(self, sock, auto_ack=True, connack_rc=0, ws=False):
        self.sock, self.auto_ack, self.connack_rc, self.ws = sock, auto_ack, connack_rc, ws
        self.packets = []                              # (type, flags, body)
        self._buf = bytearray()
        self._wsbuf = bytearray()                      # raw WebSocket bytes (ws=True)
        self._lock = threading.Lock()
        self._done = threading.Event()
        self.thread = threading.Thread(target=self._run, name="wire-peer", daemon=True)
        self.thread.start()

    def _run(self):
        try:
            while not self._done.is_set():
                if not select.select([self.sock], [], [], 0.05)[0]:
                    continue
                data = self.sock.recv(65536)
                if not data:
                    return
                self._feed(data)
        except OSError:
            return

    def _send(self, data):
        if self.ws:                                    # a server frame: binary, final, unmasked
            size = len(data)
            head = bytes([0x82, size]) if size < 126 else bytes([0x82, 126]) + struct.pack("!H", size)
            data = head + data
        self.sock.send(data)

    def _feed(self, data):
        if not self.ws:
            self._feed_mqtt(data)
            return
        self._wsbuf += data                            # client frames: masked, one MQTT chunk each
        while len(self._wsbuf) >= 2:
            size, pos = self._wsbuf[1] & 0x7F, 2
            if size == 126:
                if len(self._wsbuf) < 4:
                    return
                size, pos = struct.unpack("!H", bytes(self._wsbuf[2:4]))[0], 4
            masked = bool(self._wsbuf[1] & 0x80)
            if len(self._wsbuf) < pos + (4 if masked else 0) + size:
                return
            key = bytes(self._wsbuf[pos:pos + 4]) if masked else b"\0\0\0\0"
            pos += 4 if masked else 0
            payload = bytearray(self._wsbuf[pos:pos + size])
            del self._wsbuf[:pos + size]
            for i in range(size):
                payload[i] ^= key[i % 4]
            self._feed_mqtt(bytes(payload))

    def _feed_mqtt(self, data):
        self._buf += data
        while len(self._buf) >= 2:
            length, mult, pos = 0, 1, 1
            while True:
                if pos >= len(self._buf):
                    return
                digit = self._buf[pos]
                length += (digit & 0x7F) * mult
                mult *= 128
                pos += 1
                if not digit & 0x80:
                    break
            if len(self._buf) < pos + length:
                return
            first, body = self._buf[0], bytes(self._buf[pos:pos + length])
            del self._buf[:pos + length]
            with self._lock:
                self.packets.append((first >> 4, first & 0xF, body))
            self._answer(first >> 4, first & 0xF, body)

    def _answer(self, ptype, flags, body):
        try:
            if ptype == 1:                              # CONNECT
                self._send(bytes([0x20, 0x02, 0x00, self.connack_rc]))
            elif ptype == 3 and (flags >> 1) & 3 == 1 and self.auto_ack:
                size = struct.unpack("!H", body[:2])[0]
                self._send(b"\x40\x02" + body[2 + size:4 + size])
        except OSError:
            pass

    def snapshot(self):
        with self._lock:
            return list(self.packets)

    def kinds(self):
        return [p[0] for p in self.snapshot()]

    def publishes(self):
        """[(topic, payload, qos, retain, dup, mid)] of every PUBLISH seen so far."""
        out = []
        for ptype, flags, body in self.snapshot():
            if ptype != 3:
                continue
            size = struct.unpack("!H", body[:2])[0]
            qos = (flags >> 1) & 3
            topic = body[2:2 + size].decode()
            rest = body[2 + size:]
            mid = struct.unpack("!H", rest[:2])[0] if qos else None
            out.append((topic, rest[2:] if qos else rest, qos, bool(flags & 1), bool(flags & 8), mid))
        return out

    def close(self):
        self._done.set()
        self.thread.join(3.0)
        self.sock.close()


class WirePaho(mqtt.Client):
    """The real paho 1.6.1 client. Only `_create_socket_connection` is replaced (a socketpair end
    instead of a TCP/TLS connection + HTTP upgrade) and the transport is set to "tcp" after
    construction so that paho does not run the WebSocket handshake itself, so `reconnect()`,
    `loop()`, `_packet_queue`, `_packet_write`, the CONNACK / PUBACK handlers, `disconnect()` and
    `_messages_reconnect_reset` are paho's own. With `ws=True` the socket handed to paho is paho's
    own `WebsocketWrapper` (frame building / `_sendbuffer`, the production framing) built WITHOUT
    its HTTP handshake over the socketpair; plain MQTT frames otherwise. TLS is NOT exercised."""

    slow, chunk, auto_ack, connack_rc, ws = 0.0, 0, True, 0, False

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._transport = "tcp"
        self.socks, self.peers = [], []
        # paho's own `loop()` builds this wake-up pair from a loopback TCP connection (blocked by the
        # network guard of conftest): give it the equivalent AF_UNIX pair, non-blocking like paho's
        self._sockpairR, self._sockpairW = socket.socketpair()
        self._sockpairR.setblocking(False)
        self._sockpairW.setblocking(False)

    def _create_socket_connection(self):
        mine, theirs = socket.socketpair()
        theirs.setblocking(True)
        sock = TaggedSock(mine, self.slow, self.chunk)
        self.socks.append(sock)
        self.peers.append(Peer(theirs, self.auto_ack, self.connack_rc, self.ws))
        if not self.ws:
            return sock
        wrapper = object.__new__(mqtt.WebsocketWrapper)       # no HTTP handshake over the pair
        wrapper.connected, wrapper._ssl, wrapper._socket = True, False, sock
        wrapper._host, wrapper._port, wrapper._path = "hub.example.test", 443, "/hub/mqtt"
        wrapper._sendbuffer, wrapper._readbuffer = bytearray(), bytearray()
        wrapper._requested_size = wrapper._payload_head = wrapper._readbuffer_head = 0
        return wrapper

    def writers(self):
        return {t for s in self.socks for t in s.writers}


@pytest.fixture
def wire():
    """`start(**opts)` -> (hub, client, peer): a started AcmHub over a WirePaho; the peer is the
    first connection's broker side (already connected = the CONNACK was handled when
    `connected=True`)."""
    made = []

    def start(max_inflight=1000, slow=0.0, chunk=0, auto_ack=True, connack_rc=0, connected=True,
              ws=False):
        def factory(**kwargs):
            client = WirePaho(**kwargs)
            client.slow, client.chunk, client.ws = slow, chunk, ws
            client.auto_ack, client.connack_rc = auto_ack, connack_rc
            return client

        hub = AcmHub(CODE, KEY, URL, None, max_inflight=max_inflight, client_factory=factory)
        made.append(hub)
        hub.start()
        client = hub._client
        wait_for(lambda: client.peers, what="the socket of the first connection")
        if connected:
            wait_for(lambda: hub.connected, what="CONNACK handled")
            wait_for(lambda: [p for p in client.peers[0].publishes() if p[0] == STATE_T],
                     what="retained online on the wire")
        return hub, client, client.peers[0]

    yield start
    for hub in made:
        hub.stop(4.0)
        for peer in getattr(hub._client, "peers", []):
            peer.close()
    leaked = [t for t in threading.enumerate() if t.name in ("acm-hub", "wire-peer") and t.is_alive()]
    assert leaked == [], "a hub or wire thread was left running"


# ======================================================================
# 1. F1 - the network thread is the only writer of the paho socket
# ======================================================================
@pytest.mark.parametrize("ws", [False, True], ids=["plain", "websocket"])
def test_f1_the_hub_makes_its_network_thread_the_owner_like_loop_start_does(wire, ws):
    hub, client, _ = wire(ws=ws)

    assert client._thread is hub._thread
    assert client._thread.name == "acm-hub" and client._thread is not threading.current_thread()


@pytest.mark.parametrize("ws", [False, True], ids=["plain", "websocket"])
def test_f1_publish_and_subscribe_from_another_thread_never_write_the_socket_there(wire, ws):
    hub, client, peer = wire(ws=ws)
    caller = threading.current_thread()

    status, _ = hub.publish("acm/line_01/N1/_state", b"online", retain=True, dedupe=True)
    client.subscribe("acm/line_01/other", 1)                      # what asyncio-side code may call
    wait_for(lambda: [p for p in peer.publishes() if p[0] == "acm/line_01/N1/_state"],
             what="the publish on the wire")
    wait_for(lambda: 8 in peer.kinds(), what="the SUBSCRIBE on the wire")

    assert status == SENT
    assert caller not in client.writers()
    assert client.writers() == {hub._thread}            # one writer: the network thread


@pytest.mark.parametrize("ws", [False, True], ids=["plain", "websocket"])
def test_f1_a_burst_of_qos1_publishes_from_a_second_thread_loses_and_duplicates_nothing(wire, ws):
    # reviewer probe 3b/3c: 300 QoS1 publishes while the network thread runs loop_write(); with a
    # slow, partially-writing socket (a real SSL write releases the GIL) two writers lost 2-5 frames
    # and sent up to 17 twice. With one writer: every frame exactly once.
    # (no partial writes over the WebSocket wrapper: paho 1.6.1 drops a packet whose frame it could
    # not write in one `send()`, which is paho's own business and not what is tested here)
    hub, client, peer = wire(slow=0.0002, chunk=0 if ws else 37, ws=ws)
    names = ["acm/line_01/n%04d/_state" % i for i in range(300)]

    for name in names:
        assert hub.publish(name, b"online", retain=True)[0] == SENT
    wait_for(lambda: len({p[0] for p in peer.publishes()} & set(names)) == 300,
             timeout=15.0, what="all 300 frames on the wire")
    time.sleep(0.3)                                            # a late duplicate would show up now

    sent = Counter(p[0] for p in peer.publishes() if p[0] in names)
    assert set(sent) == set(names) and set(sent.values()) == {1}, (
        "lost %d, duplicated %d" % (300 - len(sent), sum(v - 1 for v in sent.values())))
    assert client.writers() == {hub._thread}
    # and every one of them was acked by the peer through paho's own PUBACK path
    wait_for(lambda: not client._out_messages, what="all PUBACKs processed")


# ======================================================================
# 2. F2 - graceful stop: retained QoS1 `offline` BEFORE the clean DISCONNECT
# ======================================================================
@pytest.mark.parametrize("ws", [False, True], ids=["plain", "websocket"])
def test_f2_stop_puts_offline_then_disconnect_on_the_real_wire(wire, ws):
    hub, client, peer = wire(ws=ws)

    began = time.monotonic()
    assert hub.stop(6.0) is True
    elapsed = time.monotonic() - began
    peer.thread.join(3.0)

    states = [p for p in peer.publishes() if p[0] == STATE_T]
    assert [(p[1], p[2], p[3]) for p in states] == [(b"online", 1, True), (b"offline", 1, True)]
    kinds = peer.kinds()
    assert kinds.index(3) < len(kinds) - 1 and kinds[-1] == 14           # DISCONNECT is the last
    last_publish = max(i for i, k in enumerate(kinds) if k == 3)
    assert last_publish < kinds.index(14)                                 # offline went out first
    assert elapsed < 1.5                                                  # PUBACK arrived: no wait
    assert hub.connected is False and hub.status()["state"] == "stopped" and not hub.alive


def test_f2_stop_waits_for_the_puback_of_offline_only_up_to_the_flush_window(wire, monkeypatch):
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.6)
    hub, client, peer = wire(auto_ack=False)                  # the broker never answers

    began = time.monotonic()
    assert hub.stop(6.0) is True
    elapsed = time.monotonic() - began
    peer.thread.join(3.0)

    kinds = peer.kinds()
    assert [p[1] for p in peer.publishes() if p[0] == STATE_T][-1] == b"offline"
    assert kinds[-1] == 14 and kinds.index(14) > max(i for i, k in enumerate(kinds) if k == 3)
    assert 0.5 <= elapsed < 3.0                               # waited for the window, not forever


# ======================================================================
# 3. F3 - dedupe per node for the shared `_claim` topic; retained keeps "the latest"
# ======================================================================
def _claim(serial, tag="a"):
    return claim_payload(serial, tag * 64, "v", "b", "1.2.3.4", serial)


def _present_claims(hub, serials, tags=None):
    tags = tags or {}
    return [hub.publish(CLAIM_T, _claim(s, tags.get(s, "a")), dedupe=True,
                        dedupe_key=CLAIM_T + "\0" + s)[0] for s in serials]


def test_f3_pending_nodes_keep_exactly_one_queued_claim_each_across_flaps():
    # reviewer probe 4: 3 cycles x 2 pending nodes grew to 6 copies. REAL paho, never connected.
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    nodes = ["N-A", "N-B", "N-C"]

    for cycle in range(6):
        results = _present_claims(hub, nodes)
        assert results == ([SENT] * 3 if cycle == 0 else [DUP] * 3)
        client.on_disconnect(client, None, 1)
        client._messages_reconnect_reset()
        client.on_connect(client, None, {}, 0)

    claims = [m for m in client._out_messages.values() if m.topic == CLAIM_T]
    assert len(claims) == 3
    assert sorted(m.payload for m in claims) == sorted(_claim(s) for s in nodes)


def test_f3_a_changed_claim_of_one_node_adds_one_copy_for_that_node_only():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    nodes = ["N-A", "N-B"]
    _present_claims(hub, nodes)

    for _ in range(3):                                         # N-B's secret changed (new hash)
        assert _present_claims(hub, nodes, {"N-B": "b"}) == [DUP, SENT if _ == 0 else DUP]
        client._messages_reconnect_reset()

    claims = [m.payload for m in client._out_messages.values() if m.topic == CLAIM_T]
    assert len(claims) == 3
    assert Counter(claims) == {_claim("N-A"): 1, _claim("N-B"): 1, _claim("N-B", "b"): 1}


def test_f3_an_ack_frees_only_the_slot_of_the_node_it_belongs_to():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    mids = {}
    for serial in ("N-A", "N-B"):
        mids[serial] = hub.publish(CLAIM_T, _claim(serial), dedupe=True,
                                   dedupe_key=CLAIM_T + "\0" + serial)[1]

    with client._out_message_mutex:
        client._do_on_publish(mids["N-A"])

    assert hub.publish(CLAIM_T, _claim("N-A"), dedupe=True, dedupe_key=CLAIM_T + "\0N-A")[0] == SENT
    assert hub.publish(CLAIM_T, _claim("N-B"), dedupe=True,
                       dedupe_key=CLAIM_T + "\0N-B") == (DUP, mids["N-B"])


def test_f3_without_a_key_the_dedupe_slot_is_the_topic_and_retained_state_follows_the_latest():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)                    # retained `online` already queued
    node_t = "acm/line_01/N-A/_state"
    first = hub.publish(node_t, b"online", retain=True, dedupe=True)
    assert first[0] == SENT
    assert hub.publish(node_t, b"online", retain=True, dedupe=True) == (DUP, first[1])

    offline = hub.publish(node_t, b"offline", retain=True, dedupe=True)
    again = hub.publish(node_t, b"online", retain=True, dedupe=True)

    # online, offline, online: the last online is NOT deduped against the FIRST online, otherwise the
    # retained state on the hub would stay `offline`
    assert offline[0] == SENT and again[0] == SENT
    assert len({first[1], offline[1], again[1]}) == 3
    assert hub.publish(node_t, b"online", retain=True, dedupe=True) == (DUP, again[1])


@pytest.mark.anyio
async def test_f3_hublink_claim_keys_are_topic_plus_nul_plus_serial(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2", state="pending"),
                            node("n3", state="approved")))
    hub = await r.up()

    await r.link.tick()

    by_topic = {}
    for (topic, *_), key in zip(hub.published, hub.dedupe_keys):
        by_topic.setdefault(topic, []).append(key)
    claim_keys = by_topic[CLAIM_T]
    assert len(claim_keys) == 2 and len(set(claim_keys)) == 2 and CLAIM_T not in claim_keys
    assert [k for k in claim_keys if "N1" in k] and [k for k in claim_keys if "N2" in k]
    for topic, keys in by_topic.items():
        if topic != CLAIM_T:
            assert keys == [topic]                             # retained topics: the topic itself


@pytest.mark.anyio
async def test_f3_over_the_real_hub_two_and_three_pending_nodes_flap_without_growing_the_queue(rig):
    client = FakeClient()

    def real(code, key, url, loop=None, **kw):
        return AcmHub(code, key, url, loop, client_factory=lambda **k: client.build(**k), **kw)

    r = rig(factory=real, nodes=StubNodes(node("n1", state="pending"), node("n2", state="pending"),
                                          node("n3", state="pending")))
    await r.link.tick()
    try:
        wait_for(lambda: "connect" in client.names(), what="connect()")
        client.deliver_connack(0)
        await asyncio.sleep(0.05)
        await r.link.tick()
        first = list(client.published)
        assert [p[0] for p in first].count(CLAIM_T) == 3

        for _ in range(4):                                      # nothing acked, four flaps
            client.on_disconnect(client, None, 1)
            client.deliver_connack(0)
            await asyncio.sleep(0.05)
            await r.link.tick()

        assert client.published == first                        # not one extra claim copy
    finally:
        await r.link.stop()


# ======================================================================
# 4. F4 - undelivered liveness changes are kept (newest wins)
# ======================================================================
@pytest.mark.anyio
@pytest.mark.parametrize("refusal", [FULL, ERROR, OFFLINE, BUSY])
async def test_f4_the_changes_of_the_other_nodes_survive_a_refused_publish(rig, refusal):
    r = rig(nodes=StubNodes(node("n1"), node("n2"), node("n3")))
    hub = await r.up()
    await r.link.tick()                                         # the three nodes, offline
    hub.ack_all()
    hub.published.clear()
    for serial in ("N1", "N2", "N3"):
        r.liveness.note_good(serial)
    hub.script.append(refusal)                                  # n1's state change is refused

    await r.link.tick()
    assert hub.published == []                                  # it stopped at n1 (and drained all)
    await r.link.tick()

    states = [(p[0], p[1]) for p in hub.published if p[0].endswith("/_state")]
    assert sorted(states) == [("acm/line_01/N1/_state", b"online"),
                              ("acm/line_01/N2/_state", b"online"),
                              ("acm/line_01/N3/_state", b"online")]
    hub.ack_all()                                               # an undropped change would now be sent again
    before = len(hub.published)
    await r.link.tick()
    assert len(hub.published) == before                         # delivered once, then forgotten


@pytest.mark.anyio
async def test_f4_a_refused_announce_of_a_new_node_keeps_the_changes_of_the_others(rig):
    r = rig(nodes=StubNodes(node("n2")))
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()
    r.nodes.nodes.insert(0, node("n0", state="pending"))        # a NEW node sorts before n2
    r.liveness.note_good("N2")
    hub.script.append(FULL)                                     # n0's announce is refused

    await r.link.tick()
    assert hub.published == [] and r.link.view()["nodes"] == 1
    await r.link.tick()

    assert [(p[0], p[1]) for p in hub.published if p[0].endswith("/_state")] == [
        ("acm/line_01/N0/_state", b"offline"), ("acm/line_01/N2/_state", b"online")]


@pytest.mark.anyio
async def test_f4_the_newest_value_wins_while_a_change_waits_for_delivery(rig):
    r = rig(nodes=StubNodes(node("n1"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()
    r.liveness.note_good("N1")
    r.liveness.note_good("N2")
    hub.script.append(FULL)                                     # n1 refused: n2's `online` waits
    await r.link.tick()

    r.clock.t += 60.0                                           # both went quiet meanwhile
    r.liveness.tick()
    await r.link.tick()

    n2 = [p[1] for p in hub.published if p[0] == "acm/line_01/N2/_state"]
    assert n2 == [b"offline"]                                   # never the stale `online`


@pytest.mark.anyio
async def test_f4_a_change_is_kept_while_the_node_list_is_not_ready_and_delivered_later(rig):
    nodes = ReadyNodes(node("n1"))
    r = rig(nodes=nodes)
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()
    r.liveness.note_good("N1")
    nodes.ready = False

    await r.link.tick()                                         # prepare() not ready: nothing sent
    nodes.ready = True
    r.clock.t += NODES_RETRY_S
    await r.link.tick()

    assert [(p[0], p[1]) for p in hub.published] == [("acm/line_01/N1/_state", b"online")]


# ======================================================================
# 5. F5 - a stuck old thread; start() after stop() on the same instance
# ======================================================================
@pytest.mark.anyio
async def test_f5_no_second_hub_with_the_same_client_id_until_the_old_thread_is_dead(rig):
    r = rig()
    old = await r.up()
    old.stuck = True                                            # stop() times out: thread lives on

    r.target = (CODE, URL.replace("hub.", "hub2."))
    for _ in range(3):
        await r.link.tick()

    assert len(r.factory.calls) == 1 and r.link.hub is None     # no new hub while the old lives
    assert r.link.error == "previous hub connection is still closing"
    assert len(old.stop_threads) == 1                           # asked to stop once, not every tick
    assert r.link.view()["state"] == "off"

    old.thread_running = False                                  # the blocked handshake finally ended
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub is r.factory.hub and r.link.hub is not old
    assert r.link.error == ""


@pytest.mark.anyio
async def test_f5_the_new_hub_for_the_old_target_waits_too_when_the_target_is_lost_and_back(rig):
    r = rig()
    old = await r.up()
    old.stuck = True
    r.target = None
    await r.link.tick()
    r.target = (CODE, URL)

    await r.link.tick()

    assert len(r.factory.calls) == 1 and r.link.error == "previous hub connection is still closing"
    old.thread_running = False
    await r.link.tick()
    assert len(r.factory.calls) == 2


class BlockingClient(FakeClient):
    """connect() blocks like a TLS/WebSocket handshake (paho: socket timeout = keepalive 60 s)."""

    def __init__(self):
        super().__init__()
        self.entered, self.release = threading.Event(), threading.Event()

    def connect(self, host, port=1883, keepalive=60):
        self._rec("connect")
        self.entered.set()
        self.release.wait(10.0)
        return 0


def test_f5_stop_returns_false_while_the_thread_is_stuck_and_true_once_it_ended(hubs):
    client = BlockingClient()
    hub, _ = hubs(client=client)
    assert hub.alive is False
    hub.start()
    assert hub.alive is True
    assert client.entered.wait(4.0)

    try:
        assert hub.stop(0.3) is False
        stuck_thread = hub._thread
        assert hub.alive is True and stuck_thread is not None      # not forgotten
        assert hub.status()["state"] != "stopped"
        hub.start()                                                # a stuck hub is not restarted
        assert hub._thread is stuck_thread
    finally:
        client.release.set()

    assert hub.stop(4.0) is True
    assert hub.alive is False and hub.status()["state"] == "stopped"


def test_f5_start_after_stop_on_the_same_instance_connects_again(hubs):
    client = FakeClient()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="first connection")
    assert hub.stop(5.0) is True and hub.alive is False
    first = hub._thread

    client.loop_script.append(connack(0))
    hub.start()
    wait_for(lambda: hub.connected, what="second connection")

    assert hub._thread is not first and hub.alive
    assert client.names().count("connect") == 2 and "reconnect" not in client.names()
    assert [s for s in client.subscribed if s[0] == "acm/line_01/_down"] == [
        ("acm/line_01/_down", 1)] * 2


# ======================================================================
# 6. F6 - HubLink.stop() resets the target; a dead hub thread
# ======================================================================
@pytest.mark.anyio
async def test_f6_a_new_tick_after_hublink_stop_builds_the_hub_again(rig):
    r = rig()
    first = await r.up()

    await r.link.stop()
    assert r.link.hub is None
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub is r.factory.hub and r.link.hub is not first


@pytest.mark.anyio
async def test_f6_a_dead_hub_thread_is_logged_once_not_rebuilt_for_30_s_then_rebuilt(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r = rig()
    dead = await r.up()
    dead.die()

    await r.link.tick()

    assert r.link.hub is None and r.link.error == "hub thread died"
    assert ("stop", URL) in r.factory.events and dead.stop_threads       # the husk is stopped
    for _ in range(3):
        r.clock.t += (DEAD_COOLDOWN_S - 0.1) / 3
        await r.link.tick()
    assert len(r.factory.calls) == 1                                      # still cooling down
    logged = [rec for rec in caplog.records if "dừng bất thường" in rec.getMessage()]
    assert len(logged) == 1 and logged[0].levelno == logging.ERROR
    assert KEY not in "\n".join(rec.getMessage() for rec in caplog.records)

    r.clock.t += 0.2
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.hub is r.factory.hub and r.link.error == ""


@pytest.mark.anyio
@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")   # the point
async def test_f6_over_the_real_hub_a_thread_that_ends_silently_is_detected(rig, caplog):
    caplog.set_level(logging.DEBUG)
    client = FakeClient()
    client.connect_script.append(SystemExit())      # not an Exception: `_run` has no handler for it

    def real(code, key, url, loop=None, **kw):
        return AcmHub(code, key, url, loop, client_factory=lambda **k: client.build(**k), **kw)

    r = rig(factory=real)
    await r.link.tick()
    hub = r.link.hub
    wait_for(lambda: not hub.alive, what="the hub thread to die")

    await r.link.tick()

    assert r.link.hub is None and r.link.error == "hub thread died"
    assert len([x for x in caplog.records if "dừng bất thường" in x.getMessage()]) == 1


# ======================================================================
# 7. F7 - reconnect_on_failure=False and the queue cap on the real client
# ======================================================================
def test_f7_the_real_client_gets_no_silent_reconnect_and_a_bounded_queue():
    hub = AcmHub(CODE, KEY, URL, None, max_inflight=50)

    client = hub._make_client()

    assert isinstance(client, mqtt.Client)
    assert client._reconnect_on_failure is False
    assert client._max_inflight_messages == 50 and client._max_queued_messages == 150


def test_f7_without_an_inflight_window_the_cap_is_left_alone():
    client = AcmHub(CODE, KEY, URL, None)._make_client()

    assert client._reconnect_on_failure is False and client._max_queued_messages == 0


def test_f7_the_queue_cap_turns_a_silent_hub_into_full_backpressure():
    hub = AcmHub(CODE, KEY, URL, None, max_inflight=2, client_factory=mqtt.Client)
    client = hub._make_client()
    hub._client = client
    client.on_connect(client, None, {}, 0)                      # the retained online is 1 of 102

    results = [hub.publish("acm/line_01/n%d/_state" % i, b"x", retain=True)[0] for i in range(110)]

    assert results.count(SENT) == 101 and results.count(FULL) == 9
    assert len(client._out_messages) == 102
    assert results[:101] == [SENT] * 101


def test_f7_a_protocol_version_refusal_does_not_trigger_paho_s_silent_downgrade(wire):
    # CONNACK rc=1 with reconnect_on_failure=True: paho switches to MQTT 3.1 and calls reconnect()
    # INSIDE the callback (a second socket at once). With False the hub's own backoff decides.
    hub, client, peer = wire(connected=False, connack_rc=1)

    wait_for(lambda: hub.status()["reconnects"] >= 1, what="the failed attempt to be handled")
    time.sleep(0.4)

    assert len(client.peers) == 1                               # no immediate second connection
    assert client._protocol == mqtt.MQTTv311
    assert hub.connected is False and hub.status()["state"] == STATUS_ERROR
    assert peer.kinds().count(1) == 1                           # exactly one CONNECT sent


# ======================================================================
# 8. F8 - STABLE_S is judged for THIS connection
# ======================================================================
def test_f8_a_connection_without_a_connack_never_resets_the_failure_counter(hubs, monkeypatch):
    import random
    import types
    seen = types.SimpleNamespace(fails=[])

    def fake_backoff(fails, rand=random.uniform):
        seen.fails.append(fails)
        return 0.01

    monkeypatch.setattr(acm_hub, "backoff_delay", fake_backoff)
    monkeypatch.setattr(acm_hub, "STABLE_S", 0.15)

    def half_dead(client):                      # TCP+WS are up but the hub never answers for >= STABLE_S
        time.sleep(0.25)
        return mqtt.MQTT_ERR_CONN_LOST

    client = FakeClient()
    client.loop_script.extend([connack(0), lost(),              # connection 1: ok, but short
                               half_dead,                       # connection 2: no CONNACK, long
                               half_dead])                      # connection 3: the same
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: len(seen.fails) >= 3, what="three failures")

    # a "ever connected" test would reset to 0 on the long connections: [1, 0, 0]
    assert seen.fails[:3] == [1, 2, 3]


def test_f8_a_connection_with_a_connack_that_lived_long_enough_still_resets(hubs, monkeypatch):
    import random
    import types
    seen = types.SimpleNamespace(fails=[])
    monkeypatch.setattr(acm_hub, "backoff_delay",
                        lambda fails, rand=random.uniform: (seen.fails.append(fails), 0.01)[1])
    monkeypatch.setattr(acm_hub, "STABLE_S", 0.15)

    def long_lived_then_lost(client):
        time.sleep(0.25)
        return mqtt.MQTT_ERR_CONN_LOST

    client = FakeClient()
    client.loop_script.extend([connack(0), long_lived_then_lost,      # conn 1: CONNACK + long
                               lost(),                                # conn 2: fails right away
                               connack(0), long_lived_then_lost])     # conn 3: CONNACK + long again
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: len(seen.fails) >= 3, what="three failures")

    assert seen.fails[:3] == [0, 1, 0]


# ======================================================================
# 9. F9 - hub_nodes() None; start failures; one bad node
# ======================================================================
class ReadyNodes(StubNodes):
    """`hub_nodes()` is None while `ready` is False (AcmNodes.prepare() not ready)."""

    def __init__(self, *nodes):
        super().__init__(*nodes)
        self.ready = True
        self.calls = 0

    def hub_nodes(self):
        self.calls += 1
        return super().hub_nodes() if self.ready else None


@pytest.mark.anyio
async def test_f9_none_from_hub_nodes_makes_the_link_wait_five_seconds(rig):
    assert NODES_RETRY_S == 5.0 and DEAD_COOLDOWN_S == 30.0       # the documented waits
    nodes = ReadyNodes(node("n1"))
    nodes.ready = False
    r = rig(nodes=nodes)
    await r.up()

    await r.link.tick()
    assert nodes.calls == 1
    r.clock.t += NODES_RETRY_S - 0.1
    await r.link.tick()
    assert nodes.calls == 1                                       # still waiting: not asked again
    r.clock.t += 0.1
    await r.link.tick()

    assert nodes.calls == 2
    nodes.ready = True
    r.clock.t += NODES_RETRY_S
    await r.link.tick()
    assert "N1/_state" in [t.split("/", 2)[2] for t in r.factory.hub.topics()]


@pytest.mark.anyio
async def test_f9_an_empty_list_is_not_a_reason_to_wait(rig):
    nodes = ReadyNodes()
    r = rig(nodes=nodes)
    await r.up()

    for _ in range(4):
        await r.link.tick()

    assert nodes.calls == 4


@pytest.mark.anyio
@pytest.mark.parametrize("error,name", [(RuntimeError("boom /srv/secret/path"), "RuntimeError"),
                                        (OSError("ca file /etc/ssl/x unreadable"), "OSError")])
async def test_f9_a_factory_failure_shows_only_the_class_name_logs_one_traceback_and_is_retried_after_the_cooldown(
        rig, caplog, error, name):
    # round 3 (review r2 C): a transient failure (unreadable CA bundle, thread start failure) is
    # retried after DEAD_COOLDOWN_S, never every second; the repeated failure adds no 2nd traceback
    caplog.set_level(logging.DEBUG)
    r = rig(factory=Factory(error=error))
    began = r.clock.t

    for _ in range(4):
        await r.link.tick()

    assert r.link.hub is None and r.link.error == name
    assert r.link.view()["error"] == name
    assert str(error) not in json.dumps(r.link.view()) and KEY not in json.dumps(r.link.view())
    traces = [rec for rec in caplog.records if rec.exc_info]
    assert len(r.factory.calls) == 1 and len(traces) == 1         # no retry storm, one traceback
    r.clock.t = began + DEAD_COOLDOWN_S - 0.1
    await r.link.tick()
    assert len(r.factory.calls) == 1                              # still inside the cooldown
    r.clock.t = began + DEAD_COOLDOWN_S
    await r.link.tick()

    assert len(r.factory.calls) == 2 and r.link.error == name     # retried exactly after it ...
    assert len([rec for rec in caplog.records if rec.exc_info]) == 1      # ... same class: no 2nd trace
    assert r.link.hub is None
    assert str(error) not in json.dumps(r.link.view()) and KEY not in json.dumps(r.link.view())


@pytest.mark.anyio
async def test_f9_a_second_exception_class_gets_its_own_traceback(rig, caplog):
    caplog.set_level(logging.DEBUG)
    factory = Factory(error=RuntimeError("a"))
    r = rig(factory=factory)
    began = r.clock.t
    await r.link.tick()
    factory.error = OSError("b")
    r.target = (CODE, URL.replace("hub.", "hub2."))

    await r.link.tick()                                           # cooling down: not even tried
    assert len(factory.calls) == 1 and r.link.error == "RuntimeError"
    r.clock.t = began + DEAD_COOLDOWN_S
    await r.link.tick()

    assert len(factory.calls) == 2 and r.link.error == "OSError"
    assert len([rec for rec in caplog.records if rec.exc_info]) == 2


@pytest.mark.anyio
@pytest.mark.parametrize("how", ["raises", "nan"])
async def test_f9_one_node_that_cannot_be_presented_does_not_stop_the_others(rig, caplog, how):
    caplog.set_level(logging.DEBUG)
    r = rig(nodes=StubNodes(node("n1"), node("n2"), node("n3", state="pending")))

    def birth(serial, channel):
        if serial == "n2":
            if how == "raises":
                raise RuntimeError("config is broken")
            return {"x": float("nan")}                            # json allow_nan=False -> ValueError
        return {"source": "modbus"}

    r.link.birth_fn = birth
    hub = await r.up()

    await r.link.tick()

    assert r.link.view()["nodes"] == 2                            # n1 and n3, n2 left for later
    topics_sent = hub.topics()
    assert "acm/line_01/N1/_birth" in topics_sent and "acm/line_01/N3/_birth" in topics_sent
    assert "acm/line_01/N2/_birth" not in topics_sent and CLAIM_T in topics_sent
    await r.link.tick()                                           # n2 is retried, the others are not
    assert hub.topics().count("acm/line_01/N1/_birth") == 1
    assert len([rec for rec in caplog.records if rec.exc_info]) == 1          # one traceback only
    r.link.birth_fn = lambda serial, channel: {"source": "modbus"}
    await r.link.tick()
    assert r.link.view()["nodes"] == 3 and "acm/line_01/N2/_birth" in hub.topics()


# ======================================================================
# 10. the seam: AcmUplink(hub_factory=...) reaches HubLink
# ======================================================================
@pytest.mark.anyio
async def test_the_uplink_forwards_its_hub_factory_to_the_link(world):
    factory = Factory()
    up = await world.boot(hub_factory=factory)
    assert up.link._hub_factory is factory

    world.hub.push("register", PEND)
    world.hub.push("status", ACT)
    await world.tick(up)                                          # /register -> pending
    await world.tick(up)                                          # /status -> active
    await up.link.tick()

    assert factory.calls == [("line_01", KEY, HUB)]
    assert up.hub_view()["state"] == "connecting"
