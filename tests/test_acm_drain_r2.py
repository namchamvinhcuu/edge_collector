# -*- coding: utf-8 -*-
"""Round 2 of the step-12b tests (see test_acm_drain.py for the drain itself): everything around it.

  I   HubLink: the `on_ack=` kwarg of the hub factory, the generation guard (a PUBACK of a replaced /
      stopped hub never reaches the drain - mids of two paho clients collide)
  J   AcmHub.epoch: +1 per successful CONNACK, visible BEFORE `connected` turns true
  K   the REAL paho 1.6.1 client over the socketpair broker harness of test_acm_hub_r2.py (no network):
      early PUBACK, a `_rec` that survives a forced reconnect (paho re-sends the SAME mid), the stale
      PUBACK of a replaced hub
  L   AcmUplink wiring: `drain` + `_drain_task`, stop order, `on_ack` end to end, /ops `acm.drain`

Every thread is joined and every wait is bounded; nothing opens a network connection (the autouse
guard of conftest.py turns a real connect red)."""
import asyncio
import logging
import struct
import threading
import time

import pytest

import edge_collector.acm_hub as acm_hub
import edge_collector.acm_hub_link as acm_hub_link
from edge_collector.acm_drain import AcmDrain
from edge_collector.acm_hub import SENT, AcmHub
from edge_collector.acm_hub_link import HubLink

from test_acm_drain import REC_T, Env, batch_of, row, small, tiny, until
from test_acm_enrol import (  # noqa: F401  (shared fakes; the autouse fixtures are re-imported)
    ACT, KEY, PEND, _env, _idle_loop, anyio_backend)
from test_acm_enrol_ui import drawacm_source, make_rig  # noqa: F401
from test_acm_hub_conn import CODE, URL, hubs, running, wait_for  # noqa: F401
from test_acm_hub_link import StubNodes, _idle_hub_run, rig, world  # noqa: F401
from test_acm_hub_r2 import WirePaho

pytestmark = pytest.mark.anyio

URL2 = "wss://hub2.example.test/other/mqtt"
STATE_T = "acm/line_01/_state"


# ======================================================================
# I. HubLink: on_ack and the generation guard
# ======================================================================
async def test_the_hub_factory_gets_an_on_ack_that_reaches_link_on_ack_for_the_current_hub(rig):
    r = rig()
    got = []
    r.link.on_ack = got.append

    hub = await r.up()
    hub.kw["on_ack"](42)

    assert callable(hub.kw["on_ack"]) and got == [42]


async def test_the_default_on_ack_is_a_harmless_no_op(rig):
    r = rig()

    hub = await r.up()

    assert hub.kw["on_ack"](7) is None


async def test_on_ack_is_looked_up_at_ack_time_not_when_the_hub_was_built(rig):
    r = rig()
    hub = await r.up()
    got = []

    r.link.on_ack = got.append                             # AcmUplink assigns it after __init__
    hub.kw["on_ack"](5)

    assert got == [5]


async def test_the_ack_of_a_replaced_hub_is_dropped_even_when_its_mid_equals_the_new_one(rig):
    r = rig()
    got = []
    r.link.on_ack = got.append
    old = await r.up()

    r.target = (CODE, "wss://hub2.example.test/other/mqtt")
    new = await r.up()
    assert new is not old and r.link.hub is new

    old.kw["on_ack"](2)                                    # paho mids restart at 1 on every client
    assert got == []
    new.kw["on_ack"](2)
    assert got == [2]


async def test_the_ack_of_a_stopped_hub_is_dropped_and_so_is_the_one_of_a_lingering_hub(rig):
    r = rig()
    got = []
    r.link.on_ack = got.append
    hub = await r.up()

    await r.link.stop()
    hub.kw["on_ack"](3)
    assert got == [] and r.link.hub is None

    again = await r.up()                                   # the same target, a brand new hub
    hub.kw["on_ack"](3)
    assert got == []
    again.kw["on_ack"](3)
    assert got == [3]


async def test_every_started_hub_gets_its_own_generation(rig):
    r = rig()
    seen = []
    r.link.on_ack = lambda mid: seen.append(mid)
    hubs_made = []
    for url in (URL, URL2, URL, URL2):
        r.target = (CODE, url)
        hubs_made.append(await r.up())

    for i, hub in enumerate(hubs_made):
        hub.kw["on_ack"](10 + i)

    assert seen == [13]                                    # only the newest one is current


# ======================================================================
# J. AcmHub.epoch
# ======================================================================
def test_epoch_starts_at_zero_and_counts_every_successful_connack(hubs):
    hub, client = running(hubs)
    assert hub.epoch == 0 and not hub.connected

    client.deliver_connack(0)
    assert hub.epoch == 1 and hub.connected

    client.on_disconnect(client, None, 1)
    assert hub.epoch == 1 and not hub.connected          # a drop is not a connect

    client.deliver_connack(0)
    client.deliver_connack(0)                              # one CONNACK = one step, no more
    assert hub.epoch == 3


def test_a_refused_connack_does_not_move_the_epoch(hubs):
    hub, client = running(hubs)
    client.deliver_connack(0)

    for rc in (1, 2, 3, 4, 5):
        client.deliver_connack(rc)

    assert hub.epoch == 1


def test_publishing_and_acking_never_move_the_epoch(hubs):
    hub, client = running(hubs)
    client.deliver_connack(0)

    status, mid = hub.publish("acm/line_01/_rec", b"[]", kind="rec")
    client.ack(mid)
    hub.publish("acm/line_01/N1/_state", b"online", retain=True, dedupe=True)

    assert status == SENT and hub.epoch == 1


def test_the_epoch_is_already_new_when_connected_turns_true(hubs):
    hub, client = running(hubs)
    seen = []
    real = hub._set_connected

    def spy(value):
        seen.append((value, hub.epoch))
        real(value)

    hub._set_connected = spy
    client.deliver_connack(0)

    assert (True, 1) in seen                               # a reader that sees connected sees epoch 1
    client.deliver_connack(0)
    assert (True, 2) in seen


# ======================================================================
# K. the REAL paho client over the socketpair broker harness
# ======================================================================
class PahoRec(WirePaho):
    """WirePaho + an optional "the PUBACK is processed before publish() returns" mode (the race the
    drain's no-await-between-publish-and-flight rule is about)."""
    early = False

    def publish(self, topic, payload=None, qos=0, retain=False, properties=None):
        info = super().publish(topic, payload, qos, retain, properties)
        if self.early and topic == REC_T:
            wait_for(info.is_published, what="the PUBACK to be handled before publish() returned")
        return info


class Paho:
    """A real `AcmHub` (or a real `HubLink` that builds one) over `PahoRec` clients, feeding the real
    `AcmDrain` of an `Env` (real sqlite store, manual clock)."""

    def __init__(self, env, auto_ack, early, via_link):
        self.env, self.auto_ack, self.early, self.via_link = env, auto_ack, early, via_link
        self.clients, self.hubs, self.rec_calls = [], [], []
        self.target = (CODE, URL)
        self.link = None
        if via_link:
            self.link = HubLink(lambda: self.target, lambda: KEY, StubNodes(),
                                hub_factory=self._link_factory)
            env.drain = AcmDrain(env.store, env.nodes, lambda: self.link.hub, clock=env.clock)
            self.link.on_ack = env.drain.acked

    # --- construction ----------------------------------------------------
    def client_factory(self, **kwargs):
        client = PahoRec(**kwargs)
        client.auto_ack, client.early = self.auto_ack, self.early
        self.clients.append(client)
        return client

    def _spy(self, hub):
        real = hub.publish

        def publish(topic, payload, **kw):
            result = real(topic, payload, **kw)
            if kw.get("kind") == "rec":
                self.rec_calls.append(result)
            return result

        hub.publish = publish
        reconnects = []
        real_request = hub.request_reconnect
        hub.request_reconnect = lambda: (reconnects.append(1), real_request())[1]
        hub.reconnect_requests = reconnects
        return hub

    def _link_factory(self, code, key, url, loop=None, **kw):
        hub = self._spy(AcmHub(code, key, url, loop, client_factory=self.client_factory, **kw))
        self.hubs.append(hub)
        return hub

    @property
    def hub(self):
        return self.link.hub if self.via_link else self.env.current

    async def start(self):
        if self.via_link:
            await self.link.tick()
        else:
            hub = self._spy(AcmHub(CODE, KEY, URL, asyncio.get_running_loop(),
                                   on_ack=self.env.drain.acked, max_inflight=1000,
                                   client_factory=self.client_factory))
            self.hubs.append(hub)
            self.env.current = hub
            hub.start()
        await self.connected()

    async def connected(self, index=-1):
        await until(lambda: self.hubs and self.hubs[index].connected, timeout=5.0,
                    what="the hub to connect")
        client = self.hubs[index]._client
        await until(lambda: client.peers and [p for p in client.peers[0].publishes()
                                              if p[0] == STATE_T], timeout=5.0,
                    what="the retained online on the wire")
        if self.via_link:
            await self.link.tick()

    def rec_on_wire(self):
        """[(peer index, topic, payload, dup, mid)] of every `_rec` PUBLISH seen by any broker side."""
        out = []
        for client in self.clients:
            for n, peer in enumerate(client.peers):
                out += [(n, p[0], p[1], p[4], p[5]) for p in peer.publishes() if p[0] == REC_T]
        return out

    async def settle(self, cond, timeout=5.0, what="the drain to settle"):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            await self.env.drain.step()
            if cond():
                return
            await asyncio.sleep(0.02)
        raise AssertionError("timed out waiting for %s" % what)

    async def close(self):
        if self.via_link:
            await self.link.stop()
        for hub in self.hubs:
            await asyncio.to_thread(hub.stop, 4.0)
        for client in self.clients:
            for peer in client.peers:
                peer.close()


@pytest.fixture
async def paho(tmp_path, monkeypatch):
    monkeypatch.setattr(acm_hub, "LOOP_S", 0.05)
    monkeypatch.setattr(acm_hub, "backoff_delay", lambda fails, rand=None: 0.05)
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.3)
    made = []

    async def build(auto_ack=True, early=False, via_link=False):
        folder = tmp_path / ("p%d" % len(made))
        folder.mkdir()
        p = Paho(Env(folder), auto_ack, early, via_link)
        made.append(p)
        await p.start()
        return p

    yield build
    for p in made:
        await p.close()
    leaked = [t for t in threading.enumerate() if t.name in ("acm-hub", "wire-peer") and t.is_alive()]
    assert leaked == [], "a hub or wire thread was left running"


@pytest.mark.parametrize("via_link", [False, True], ids=["hub", "hublink"])
async def test_a_message_acked_before_publish_returns_is_still_deleted_exactly_once(paho, via_link):
    # IF-PREMISE: no await separates hub.publish() from recording the flight, and the callback runs on
    # the loop later - so a PUBACK that paho handled BEFORE publish() returned is not lost.
    p = await paho(early=True, via_link=via_link)
    env = p.env
    total = 0

    for i in range(12):
        env.push(batch_of([row("N1", i * 10 + k) for k in range(i + 1)]))
        total += i + 1
        await env.drain.step()                                # published; the ack is already queued
        await p.settle(lambda: env.store.acm_outbox_stats()["rows"] == 0, what="the early ack")

    assert env.drain.view()["sent_rows"] == total and env.drain.view()["sent_batches"] == 12
    assert len(env.calls["acm_outbox_delete"]) == 12 and env.stored() == []
    assert len(p.rec_calls) == 12 and all(status == SENT for status, _ in p.rec_calls)
    assert len(p.rec_on_wire()) == 12                          # one PUBLISH per message, no resend
    assert env.drain.view()["inflight_rows"] == 0 and env.drain.view()["error"] == ""
    assert not p.hub.rec_in_flight


@pytest.mark.parametrize("via_link", [False, True], ids=["hub", "hublink"])
async def test_a_rec_flight_survives_a_forced_reconnect_and_the_resend_is_the_same_mid(paho, via_link):
    p = await paho(auto_ack=False, via_link=via_link)       # the broker holds back the PUBACK
    env = p.env
    first = batch_of([row("N1", i) for i in range(5)])
    second = tiny(4000, node="N2", tag=1)
    env.push(first, second)
    hub = p.hub

    await env.drain.step()
    await until(lambda: p.rec_on_wire(), what="the _rec on the first connection")
    sent = p.rec_on_wire()
    assert len(sent) == 1 and sent[0][3] is False
    mid = sent[0][4]
    assert len(env.ids()) == 2 and env.drain.view()["inflight_rows"] == 5

    p.clients[0].auto_ack = True                              # the NEXT connection answers
    env.clock.advance(15.0)
    await env.drain.step()                                    # no PUBACK in 15 s: forced reconnect
    assert len(hub.reconnect_requests) == 1 and env.drain.view()["forced_reconnects"] == 1
    assert len(p.rec_calls) == 1                              # the drain did NOT publish a second copy

    await p.settle(lambda: len(env.ids()) == 1, what="the resend to be acked")
    wire = p.rec_on_wire()

    assert [(w[0], w[3]) for w in wire[:2]] == [(0, False), (1, True)]     # resend: dup flag set
    assert wire[0][4] == wire[1][4] == mid and wire[0][2] == wire[1][2]    # SAME mid, SAME bytes
    assert hub.epoch == 2 and len(hub.reconnect_requests) == 1
    assert [c for c in wire if c[2] == wire[0][2]] == wire[:2]             # no third copy of it
    assert env.view()["sent_rows"] == 5 and env.view()["error"] == ""
    assert len(p.rec_calls) == 2                              # the 2nd call is the NEXT batch
    # exactly the first batch is gone; the second one goes out as a NEW message
    await p.settle(lambda: env.stored() == [], what="the second batch to be acked")
    assert env.view()["sent_rows"] == 5 + 4000
    all_rec = p.rec_on_wire()
    assert len({w[4] for w in all_rec}) == 2 and len(all_rec) == 3        # 2 messages, 3 PUBLISH frames


async def test_the_stale_puback_of_a_replaced_hub_with_the_same_mid_deletes_nothing(paho):
    p = await paho(auto_ack=False, via_link=True)
    env = p.env
    env.push(batch_of([row("N1", i) for i in range(5)]))
    old = p.hub
    old_ack = old._cb_ack                                     # the lambda HubLink gave to that hub

    await env.drain.step()
    await until(lambda: p.rec_on_wire(), what="the _rec on the old hub")
    mid = p.rec_on_wire()[0][4]

    p.target = (CODE, URL2)                                   # the target changes: new hub, new client
    for _ in range(100):
        await p.link.tick()
        if p.link.hub is not old and p.link.hub is not None and p.link.hub.connected:
            break
        await asyncio.sleep(0.03)
    new = p.link.hub
    assert new is not old and new.connected
    await p.connected()

    await env.drain.step()                                    # flight forgotten, sent again
    await until(lambda: len(p.rec_on_wire()) == 2, what="the re-send on the new hub")
    new_mid = p.rec_on_wire()[1][4]
    assert new_mid == mid                                     # the premise: the mids COLLIDE

    old_ack(mid)                                              # a late PUBACK of the old client
    await env.drain.step()
    assert len(env.ids()) == 1 and env.view()["sent_rows"] == 0   # NOT deleted

    new_client = new._client
    new_client.peers[0]._send(b"\x40\x02" + struct.pack("!H", new_mid))   # the real PUBACK
    await p.settle(lambda: env.stored() == [], what="the real PUBACK to delete")
    assert env.view()["sent_rows"] == 5 and len(env.calls["acm_outbox_delete"]) == 1


# ======================================================================
# L. AcmUplink wiring
# ======================================================================
class UpHub:
    """A minimal hub for the uplink: what HubLink and the drain use of an AcmHub."""

    def __init__(self, factory, code, key, url, loop, kw):
        self.factory, self.code, self.url, self.loop, self.kw = factory, code, url, loop, kw
        self.connected = False
        self.epoch = 1
        self.published = []
        self.reconnects = 0
        self._alive = False
        self.next_mid = 10

    @property
    def alive(self):
        return self._alive

    def start(self):
        self._alive = True

    def stop(self, timeout=0.0):
        self.factory.events.append("hub.stop")
        self._alive = False
        return True

    def status(self):
        return {"state": "connected" if self.connected else "connecting", "error": "",
                "reconnects": 0, "connected_since": 0.0, "host": "hub.example.test"}

    def request_reconnect(self):
        self.reconnects += 1

    def publish(self, topic, payload, *, retain=False, dedupe=False, kind="", dedupe_key=None):
        mid, self.next_mid = self.next_mid, self.next_mid + 1
        self.published.append((topic, payload, kind, mid))
        return SENT, mid


class UpFactory:
    def __init__(self):
        self.hubs, self.events = [], []

    def __call__(self, code, key, url, loop=None, **kw):
        hub = UpHub(self, code, key, url, loop, kw)
        self.hubs.append(hub)
        return hub

    @property
    def hub(self):
        return self.hubs[-1]

    def recs(self, hub=None):
        return [p for p in (hub or self.hub).published if p[2] == "rec"]


async def boot_active(world):
    up = await world.boot()
    factory = UpFactory()
    up.link._hub_factory = factory
    world.hub.push("register", PEND)
    world.hub.push("status", ACT)
    await world.tick(up)                                    # /register -> pending
    await world.tick(up)                                    # /status -> active
    await up.link.tick()                                    # the hub is built
    return up, factory


@pytest.fixture
def idle_drain(monkeypatch):
    """The wired drain loop must not run its own 1 s ticks while a test calls `drain.step()`."""
    async def idle(self, stopping):
        await stopping.wait()

    monkeypatch.setattr(AcmDrain, "run", idle)


async def test_start_builds_the_drain_wires_the_ack_and_runs_one_task_on_the_stopping_event(
        world, monkeypatch):
    seen = []

    async def recorder(self, stopping):
        seen.append((self, stopping))
        await stopping.wait()

    monkeypatch.setattr(AcmDrain, "run", recorder)

    up = await world.boot()
    await asyncio.sleep(0)

    assert isinstance(up.drain, AcmDrain)
    assert up.drain.store is world.store and up.drain.nodes is up.nodes
    assert up.link.on_ack == up.drain.acked
    assert seen == [(up.drain, up._stopping)]                 # `drain.run(self._stopping)`
    assert up._drain_task is not None and not up._drain_task.done()
    sentinel = object()
    up.link.hub = sentinel
    assert up.drain._hub_fn() is sentinel                     # follows the link's CURRENT hub
    up.link.hub = None                                        # (teardown stops whatever is there)


async def test_stop_cancels_the_drain_loop_before_the_hub_is_stopped_and_logs_nothing(world, caplog):
    caplog.set_level(logging.DEBUG)
    up, factory = await boot_active(world)
    task = up._drain_task
    assert task is not None and not task.done()
    order = []
    real_link_stop = up.link.stop

    async def spy():
        order.append(("link.stop", task.done(), task.cancelled()))
        await real_link_stop()

    up.link.stop = spy

    await up.stop()
    await asyncio.sleep(0)

    assert order == [("link.stop", True, True)]               # gone BEFORE the hub is torn down
    assert factory.events == ["hub.stop"] and up._drain_task is None
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


async def test_a_drain_loop_that_ends_by_itself_is_logged_and_one_that_raises_names_only_the_class(
        world, caplog, monkeypatch):
    async def boom(self, stopping):
        raise RuntimeError("secret-looking detail " + KEY)

    monkeypatch.setattr(AcmDrain, "run", boom)
    caplog.set_level(logging.DEBUG)

    up = await world.boot()
    await asyncio.wait({up._drain_task}, timeout=2)
    await asyncio.sleep(0)

    messages = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert "profile acm: vòng xả outbox đã dừng bất thường: RuntimeError" in messages
    assert not [m for m in messages if KEY in m or "secret-looking" in m]


async def test_the_wired_drain_publishes_on_the_link_hub_and_deletes_on_that_hubs_own_ack(
        world, idle_drain):
    up, factory = await boot_active(world)
    hub = factory.hub
    hub.connected = True
    world.store.acm_outbox_push([small(3, tag=1), tiny(4000, tag=2)])
    assert world.store.acm_outbox_stats()["rows"] == 4003

    await up.drain.step()

    recs = factory.recs()
    assert len(recs) == 1 and recs[0][0] == "acm/line_01/_rec"      # `hub.code`, kind="rec"
    mid = recs[0][3]
    hub.kw["on_ack"](mid + 1)                                  # another message's PUBACK
    await up.drain.step()
    assert world.store.acm_outbox_stats()["rows"] == 4003

    hub.kw["on_ack"](mid)                                      # factory kwarg -> link -> drain
    await up.drain.step()

    assert world.store.acm_outbox_stats()["rows"] == 4000      # the first batch is gone ...
    assert len(factory.recs()) == 2                            # ... and the next one went out
    assert up.drain_view()["sent_rows"] == 3 and up.drain_view()["inflight_rows"] == 4000


async def test_a_replaced_link_hub_gets_the_rows_again_and_the_old_hubs_ack_deletes_nothing(
        world, idle_drain):
    up, factory = await boot_active(world)
    old = factory.hub
    old.connected = True
    world.store.acm_outbox_push([small(3, tag=1)])
    await up.drain.step()
    old_mid = factory.recs(old)[0][3]

    await up.link.stop()                                       # the old hub goes
    await up.link.tick()                                       # a new one is built
    new = factory.hub
    assert new is not old
    new.connected = True
    await up.drain.step()

    assert len(factory.recs(new)) == 1 and factory.recs(new)[0][1] == factory.recs(old)[0][1]
    assert factory.recs(new)[0][3] == old_mid                  # the premise: the mids COLLIDE
    old.kw["on_ack"](old_mid)                                  # the late PUBACK of the OLD hub
    await up.drain.step()
    assert world.store.acm_outbox_stats()["rows"] == 3

    new.kw["on_ack"](factory.recs(new)[0][3])
    await up.drain.step()
    assert world.store.acm_outbox_stats()["rows"] == 0


async def test_stopping_with_a_batch_in_flight_leaves_the_rows_in_the_outbox(world):
    up, factory = await boot_active(world)
    hub = factory.hub
    hub.connected = True
    world.store.acm_outbox_push([small(3, tag=1)])
    deadline = time.monotonic() + 5.0
    while not factory.recs() and time.monotonic() < deadline:
        await asyncio.sleep(0.05)                              # the REAL loop publishes it (1 s tick)
    assert len(factory.recs()) == 1 and up.drain_view()["inflight_rows"] == 3

    await up.stop()

    assert world.store.acm_outbox_stats()["rows"] == 3         # durable: sent again after a restart
    assert len(factory.recs()) == 1 and hub.reconnects == 0


async def test_the_drain_view_has_the_documented_keys_and_no_secret(world):
    up, _ = await boot_active(world)

    view = up.drain_view()

    assert set(view) == {"inflight_rows", "inflight_age_s", "sent_rows", "sent_batches",
                         "filtered_rows", "unsendable_rows", "forced_reconnects",
                         "replayed_rows", "replayed_batches", "replay_buffer_bytes", "error"}
    assert view == up.drain.view()
    assert KEY not in repr(view)


# ======================================================================
# /ops
# ======================================================================
async def test_ops_state_carries_the_live_drain_numbers(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    rig.up.drain.sent_rows, rig.up.drain.filtered_rows, rig.up.drain.forced = 7, 2, 3
    rig.up.drain.error = "read: OperationalError"

    drain = rig.client.get("/ops/api/state").json()["acm"]["drain"]

    assert drain["sent_rows"] == 7 and drain["filtered_rows"] == 2
    assert drain["forced_reconnects"] == 3 and drain["error"] == "read: OperationalError"
    assert drain == rig.up.drain_view()


async def test_ops_state_carries_the_unsendable_rows_value(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    rig.up.drain.unsendable_rows = 4                           # a poisoned batch that could not be encoded

    drain = rig.client.get("/ops/api/state").json()["acm"]["drain"]

    assert drain["unsendable_rows"] == 4 and drain["filtered_rows"] == 0


def test_ops_page_has_the_seven_drain_cards_in_the_acm_panel():
    body = drawacm_source()

    for label, field in (("Hàng đã gửi hub (PUBACK)", "a.drain.sent_rows"),
                         ("Hàng đang chờ PUBACK", "a.drain.inflight_rows"),
                         ("Ép nối lại do không PUBACK (lần)", "a.drain.forced_reconnects"),
                         ("Hàng phát lại sau nối lại", "a.drain.replayed_rows"),
                         ("Hàng bỏ (node thu hồi/từ chối)", "a.drain.filtered_rows"),
                         ("Hàng bỏ (lô hỏng không mã hoá được)", "a.drain.unsendable_rows"),
                         ("Lỗi xả outbox", "a.drain.error")):
        assert label in body and field in body, (label, field)
    assert body.count("a.drain ?") == 7                      # guarded: an old state has no `drain`
