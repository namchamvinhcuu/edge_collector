# -*- coding: utf-8 -*-
"""Tests for `HubLink` (edge_collector/acm_hub_link.py), the AcmUplink wiring of step 12a
(`_hub_target`, `attach`, `hub_view`, `stop`), `AcmNodes.hub_nodes()`, `EdgeAgent._acm_birth_config`
and the `acm.hub` key + cards of /ops. The connection layer itself is in test_acm_hub_conn.py.

Most tests give HubLink a recording `FakeHub` (a stand-in for AcmHub that emulates its dedupe:
an identical topic+payload that was not acked answers DUP); two run HubLink over the REAL `AcmHub`
with a scripted fake paho client (no socket). The autouse `_inert_acm_hub` of conftest.py keeps
every other `AcmUplink` away from a real client; the tests here pass their own factory."""
import asyncio
import hashlib
import json
import logging
import re
import threading
from collections import deque

import pytest

import edge_collector.acm_hub_link as acm_hub_link
import edge_collector.ops_api as ops_api
from edge_collector.acm_hub import BUSY, DUP, ERROR, FULL, OFFLINE, SENT, AcmHub
from edge_collector.acm_hub_link import HubLink, local_ip
from edge_collector.acm_identity import EDGE_VERSION
from edge_collector.acm_nodes import BOARD, KV_PREFIX, KV_SECRETS, AcmNodes
from edge_collector.acm_rows import NodeLiveness
from edge_collector.config import settings
from edge_collector.store import Store

from test_acm_enrol import (  # noqa: F401  (shared fakes; autouse fixtures re-imported)
    ACT, ACTIVE, HUB, KEY, PEND, REJ, REV, UNK, World, R, _env, _idle_loop, anyio_backend)
from test_acm_enrol_ui import drawacm_source, make_rig  # noqa: F401
from test_acm_hub_conn import FakeClient, wait_for
from test_smt_uplink import _make_agent

pytestmark = pytest.mark.anyio

real_run = HubLink.run               # captured BEFORE the autouse fixture below patches it
CODE = "line_01"
URL = "wss://hub.example.test/hub/mqtt"
URL2 = "wss://hub2.example.test/other/mqtt"
HEX64 = re.compile(r"^[0-9a-f]{64}\Z")


@pytest.fixture(autouse=True)
def _idle_hub_run(monkeypatch):
    """AcmUplink.start() must not run the 1 s hub loop of its own: tests call `link.tick()`."""
    async def idle(self, stopping):
        await stopping.wait()

    monkeypatch.setattr(HubLink, "run", idle)


# ----------------------------------------------------------------------
# fakes
# ----------------------------------------------------------------------
class FakeHub:
    """What HubLink needs of an AcmHub. `script` = statuses publish() answers next (before any
    real work); otherwise SENT, or DUP while an identical un-acked copy is queued."""

    def __init__(self, factory, code, key, url, loop, kwargs):
        self.factory, self.code, self.key, self.url, self.loop, self.kw = (
            factory, code, key, url, loop, kwargs)
        self.connected = False
        self.stop_threads = []
        self.published = []                  # (topic, payload, retain, dedupe, kind)
        self.dedupe_keys = []                # dedupe_key passed with each recorded publish
        self.queued = {}
        self.script = deque()
        self.attempts = 0
        self.next_mid = 1
        self._started = False
        self.thread_running = False          # the network thread (alive = started and running)
        self.stuck = False                   # stop() times out: returns False, the thread lives on

    @property
    def alive(self):
        """Same contract as AcmHub.alive: the network thread exists and is running."""
        return self._started and self.thread_running

    def start(self):
        self._started = True
        self.thread_running = True
        self.factory.events.append(("start", self.url))

    def die(self):
        """The network thread ends by itself (an unexpected exception out of `_run`)."""
        self.thread_running = False

    def stop(self, timeout=0.0):
        self.stop_threads.append(threading.get_ident())
        self.factory.events.append(("stop", self.url))
        if self.stuck:
            return False                     # blocked connect/handshake: thread still alive
        self.thread_running = False
        return True

    def status(self):
        return {"state": "connected" if self.connected else "connecting", "error": "e!",
                "reconnects": 3, "host": "hub.example.test"}

    def publish(self, topic, payload, *, retain=False, dedupe=False, kind="", dedupe_key=None):
        self.attempts += 1
        forced = self.script.popleft() if self.script else None     # None = behave normally
        if forced is not None:
            return forced, None
        key = topic if dedupe_key is None else dedupe_key           # the AcmHub default
        if dedupe and self.queued.get(key) == payload:
            return DUP, 1
        self.published.append((topic, payload, retain, dedupe, kind))
        self.dedupe_keys.append(key)
        self.queued[key] = payload
        self.next_mid += 1
        return SENT, self.next_mid

    def ack_all(self):
        self.queued.clear()

    def topics(self):
        return [p[0] for p in self.published]


class Factory:
    def __init__(self, error=None):
        self.error = error
        self.calls = []
        self.hubs = []
        self.events = []

    def __call__(self, code, key, url, loop=None, **kwargs):
        self.calls.append((code, key, url))
        self.events.append(("new", url))
        if self.error is not None:
            raise self.error
        hub = FakeHub(self, code, key, url, loop, kwargs)
        self.hubs.append(hub)
        return hub

    @property
    def hub(self):
        return self.hubs[-1]


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class StubNodes:
    def __init__(self, *nodes):
        self.nodes = list(nodes)

    def hub_nodes(self):
        return [dict(n) for n in self.nodes]


def node(serial="n1", state="approved", channel="temp", acm_serial=None, sha=None, name=None):
    acm_serial = acm_serial or serial.upper()
    return {"acm_serial": acm_serial, "serial": serial, "name": name or serial, "state": state,
            "channel": channel, "secret_sha256": sha or hashlib.sha256(serial.encode()).hexdigest()}


class Rig:
    def __init__(self, target=(CODE, URL), nodes=None, key=KEY, factory=None):
        self.target = target
        self.key = key
        self.clock = Clock()
        self.factory = factory or Factory()
        self.nodes = nodes if nodes is not None else StubNodes()
        self.liveness = NodeLiveness(offline_s=30.0, clock=self.clock)
        self.births = []
        self.ips = []
        self.link = HubLink(lambda: self.target, lambda: self.key, self.nodes,
                            hub_factory=self.factory, ip_fn=self._ip, clock=self.clock)
        self.link.liveness = self.liveness
        self.link.birth_fn = self._birth

    def _ip(self):
        self.ips.append(1)
        return "10.0.0.5"

    def _birth(self, serial, channel):
        self.births.append((serial, channel))
        return {"source": "modbus"}

    async def up(self):
        """Tick until the hub exists, then mark it connected."""
        await self.link.tick()
        self.factory.hub.connected = True
        return self.factory.hub

    async def close(self):
        await self.link.stop()


@pytest.fixture
async def rig():
    made = []

    def build(**kw):
        r = Rig(**kw)
        made.append(r)
        return r

    yield build
    for r in made:
        await r.close()


def topics_of(hub):
    return [t.split("/", 2)[2] for t in hub.topics()]


def body(hub, suffix):
    matches = [p for p in hub.published if p[0].endswith(suffix)]
    assert len(matches) == 1, (suffix, hub.topics())
    return matches[0]


# ======================================================================
# 1. lifecycle: when a hub exists
# ======================================================================
async def test_no_hub_while_there_is_no_target(rig):
    r = rig(target=None)

    for _ in range(3):
        await r.link.tick()

    assert r.factory.calls == [] and r.link.hub is None
    assert r.link.view() == {"state": "off", "error": "", "reconnects": 0, "host": "", "nodes": 0}


async def test_hub_is_created_started_with_the_key_loop_callbacks_and_inflight_window(rig,
                                                                                    monkeypatch):
    monkeypatch.setattr(settings, "acm_max_nodes", 500)
    r = rig()

    await r.link.tick()
    await r.link.tick()

    assert r.factory.calls == [(CODE, KEY, URL)]                # created once, not per tick
    hub = r.factory.hub
    assert r.factory.events == [("new", URL), ("start", URL)]
    assert hub.loop is asyncio.get_running_loop()
    assert hub.kw["on_connected"] == r.link._on_connected
    assert hub.kw["on_disconnected"] == r.link._on_disconnected
    assert hub.kw["max_inflight"] == 3 * 500 + 20
    assert r.link.hub is hub


async def test_inflight_window_has_a_floor_of_20(rig, monkeypatch):
    monkeypatch.setattr(settings, "acm_max_nodes", 1)
    r = rig()

    await r.link.tick()

    assert r.factory.hub.kw["max_inflight"] == 23


async def test_a_changed_target_stops_the_old_hub_off_the_loop_thread_then_starts_the_new(rig):
    r = rig()
    old = await r.up()

    r.target = (CODE, URL2)
    await r.link.tick()

    assert r.factory.events == [("new", URL), ("start", URL), ("stop", URL),
                                ("new", URL2), ("start", URL2)]
    assert old.stop_threads and old.stop_threads[0] != threading.get_ident()
    assert r.link.hub is r.factory.hub and r.link.hub.url == URL2


async def test_a_changed_code_restarts_the_hub_too(rig):
    r = rig()
    await r.up()

    r.target = ("line_02", URL)
    await r.link.tick()

    assert [c[0] for c in r.factory.calls] == [CODE, "line_02"]
    assert r.factory.events.count(("stop", URL)) == 1


async def test_losing_the_target_stops_the_hub_and_forgets_what_was_presented(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    await r.link.tick()
    assert r.link.view()["nodes"] == 1

    r.target = None
    await r.link.tick()

    assert r.link.hub is None and hub.stop_threads
    assert r.link.view()["state"] == "off" and r.link.view()["nodes"] == 0
    r.target = (CODE, URL)
    new = await r.up()
    await r.link.tick()
    assert new is not hub and "N1/_state" in topics_of(new)      # presented again from scratch


async def test_an_unchanged_target_never_restarts_the_hub(rig):
    r = rig()
    hub = await r.up()

    for _ in range(5):
        await r.link.tick()

    assert r.factory.hubs == [hub] and hub.stop_threads == []


@pytest.mark.parametrize("code", ["a/b", "a+b", "a#", "", "a b", "x" * 65, None, 5])
async def test_an_invalid_code_never_reaches_the_hub_factory(rig, code):
    r = rig(target=(code, URL))

    for _ in range(3):
        await r.link.tick()

    assert r.factory.calls == [] and r.link.hub is None
    assert r.link.error == "invalid edge code" and r.link.view()["error"] == "invalid edge code"


async def test_a_valid_target_after_an_invalid_one_clears_the_error(rig):
    r = rig(target=("a/b", URL))
    await r.link.tick()

    r.target = (CODE, URL)
    await r.link.tick()

    assert r.link.error == "" and r.factory.calls == [(CODE, KEY, URL)]


async def test_a_factory_value_error_sets_the_error_without_the_key_and_is_not_retried(rig, caplog):
    caplog.set_level(logging.DEBUG)
    r = rig(factory=Factory(error=ValueError("hub url is not a valid wss:// url")))

    for _ in range(6):
        await r.link.tick()

    assert len(r.factory.calls) == 1                          # no retry storm
    assert r.link.hub is None and r.link.error == "hub url is not a valid wss:// url"
    assert KEY not in json.dumps(r.link.view())
    assert KEY not in "\n".join(rec.getMessage() + repr(rec.args) for rec in caplog.records)
    r.target = (CODE, URL2)                                   # a new target IS tried again
    await r.link.tick()
    assert len(r.factory.calls) == 2


async def test_the_real_hub_refuses_a_missing_key_and_the_link_survives(rig):
    r = rig(key="", factory=AcmHub)

    await r.link.tick()

    assert r.link.hub is None and r.link.error == "missing edge key"


async def test_the_real_hub_refuses_a_ws_url_and_the_error_has_no_key(rig):
    r = rig(target=(CODE, "ws://hub.example.test/mqtt"), factory=AcmHub)

    await r.link.tick()

    assert r.link.hub is None and KEY not in r.link.error and "wss" in r.link.error


async def test_run_logs_an_unexpected_error_once_per_class_and_keeps_ticking(rig, monkeypatch,
                                                                            caplog):
    monkeypatch.setattr(acm_hub_link, "TICK_S", 0.01)
    monkeypatch.setattr(HubLink, "run", real_run)
    caplog.set_level(logging.DEBUG)
    r = rig()
    ticks = []

    def target():
        ticks.append(1)
        raise RuntimeError("target exploded")

    r.link._target_fn = target
    stopping = asyncio.Event()
    task = asyncio.create_task(r.link.run(stopping))

    for _ in range(300):
        if len(ticks) >= 4:
            break
        await asyncio.sleep(0.01)
    stopping.set()
    await asyncio.wait_for(task, 2)

    errors = [rec for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert len(ticks) >= 4 and len(errors) == 1 and errors[0].exc_info is not None


async def test_run_lets_cancellation_through(rig, monkeypatch):
    monkeypatch.setattr(HubLink, "run", real_run)
    r = rig(target=None)
    task = asyncio.create_task(r.link.run(asyncio.Event()))
    await asyncio.sleep(0.02)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


async def test_run_returns_when_stopping_is_set_and_leaves_the_hub_for_stop(rig, monkeypatch):
    monkeypatch.setattr(HubLink, "run", real_run)
    r = rig()
    stopping = asyncio.Event()
    task = asyncio.create_task(r.link.run(stopping))
    for _ in range(300):
        if r.factory.hubs:
            break
        await asyncio.sleep(0.01)

    stopping.set()
    await asyncio.wait_for(task, 2)

    assert r.link.hub is r.factory.hubs[0]          # stop() is a separate, awaited step
    await r.link.stop()
    assert r.link.hub is None and r.factory.hubs[0].stop_threads


# ======================================================================
# 2. presentation on the hub
# ======================================================================
async def test_a_pending_node_gets_state_birth_and_claim_with_the_exact_wire_format(rig):
    r = rig(nodes=StubNodes(node("dev-1", state="pending", acm_serial="Z-dev-1", sha="ab" * 32,
                                 name="Dev One")))
    hub = await r.up()
    r.liveness.note_good("Z-dev-1")

    await r.link.tick()

    assert hub.topics() == ["acm/line_01/Z-dev-1/_state", "acm/line_01/Z-dev-1/_birth",
                            "acm/line_01/_claim"]
    state, birth, claim = hub.published
    assert state[1:] == (b"online", True, True, "")             # retained, deduped, plain
    assert birth[2:] == (True, True, "") and claim[2:] == (False, True, "")
    assert json.loads(birth[1]) == {"fw": EDGE_VERSION, "board": BOARD, "ip": "10.0.0.5",
                                    "config": {"source": "modbus"}}
    assert len(birth[1]) <= 16384
    assert r.births == [("dev-1", "temp")]
    claim_json = json.loads(claim[1])
    assert claim_json == {"serial": "Z-dev-1", "secret_sha256": "ab" * 32, "fw": EDGE_VERSION,
                          "board": BOARD, "ip": "10.0.0.5", "rssi": 0, "name": "Dev One"}
    assert HEX64.match(claim_json["secret_sha256"])


async def test_a_node_that_has_not_been_seen_alive_is_published_offline(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()

    await r.link.tick()

    assert body(hub, "N1/_state")[1] == b"offline"


async def test_an_approved_node_gets_state_and_birth_but_no_claim(rig):
    r = rig(nodes=StubNodes(node("n1", state="approved"), node("n2", state="active"),
                            node("n3", state="banana")))
    hub = await r.up()

    await r.link.tick()

    assert sorted(topics_of(hub)) == sorted(
        ["N1/_state", "N1/_birth", "N2/_state", "N2/_birth", "N3/_state", "N3/_birth"])
    assert not [t for t in hub.topics() if t.endswith("_claim")]


async def test_claim_only_for_pending_nodes_among_several(rig):
    r = rig(nodes=StubNodes(node("n1", state="approved"), node("n2", state="pending"),
                            node("n3", state="active")))
    hub = await r.up()

    await r.link.tick()

    claims = [p for p in hub.published if p[0] == "acm/line_01/_claim"]
    assert len(claims) == 1 and json.loads(claims[0][1])["serial"] == "N2"


async def test_every_node_topic_is_a_retained_qos1_publish_with_dedupe_and_claim_is_not_retained(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2")))
    hub = await r.up()

    await r.link.tick()

    for topic, payload, retain, dedupe, kind in hub.published:
        assert dedupe is True and kind == ""
        assert retain is (not topic.endswith("/_claim")), topic


async def test_a_node_is_presented_once_per_connection_not_every_tick(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2")))
    hub = await r.up()

    await r.link.tick()
    first = list(hub.published)
    for _ in range(5):
        await r.link.tick()

    assert hub.published == first and len(first) == 5
    assert r.link.view()["nodes"] == 2 and r.births == [("n1", "temp"), ("n2", "temp")]


async def test_nothing_is_published_while_the_hub_is_not_connected(rig):
    r = rig(nodes=StubNodes(node("n1")))
    await r.link.tick()                                  # hub exists, connected stays False

    for _ in range(3):
        await r.link.tick()

    assert r.factory.hub.published == [] and r.factory.hub.attempts == 0


async def test_a_liveness_change_publishes_only_that_nodes_state(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    hub.published.clear()
    hub.ack_all()

    r.liveness.note_good("N2")
    await r.link.tick()

    assert hub.published == [("acm/line_01/N2/_state", b"online", True, True, "")]
    hub.ack_all()
    r.clock.t += 60.0
    r.liveness.tick()
    await r.link.tick()
    assert hub.published[-1] == ("acm/line_01/N2/_state", b"offline", True, True, "")
    assert len(hub.published) == 2


async def test_a_new_node_is_announced_alone_after_the_others(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    await r.link.tick()
    hub.published.clear()

    r.nodes.nodes.append(node("n2", state="pending"))
    await r.link.tick()

    assert hub.topics() == ["acm/line_01/N2/_state", "acm/line_01/N2/_birth",
                            "acm/line_01/_claim"]


async def test_a_node_with_a_hostile_serial_is_skipped_and_the_others_still_go(rig):
    r = rig(nodes=StubNodes(node("n1", acm_serial="a/b"), node("n2", acm_serial="x#y"),
                            node("n3", acm_serial="a+b"), node("ok")))
    hub = await r.up()

    await r.link.tick()

    assert sorted(topics_of(hub)) == ["OK/_birth", "OK/_state"]


async def test_after_a_reconnect_the_whole_presentation_repeats_once_the_old_copies_are_acked(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    assert len(hub.published) == 5
    hub.ack_all()

    hub.connected = False
    hub.kw["on_disconnected"]()
    hub.connected = True
    hub.kw["on_connected"]()
    await r.link.tick()

    assert len(hub.published) == 10 and r.link.view()["nodes"] == 2


async def test_after_a_reconnect_identical_queued_copies_are_not_pushed_again(rig):
    r = rig(nodes=StubNodes(node("n1", state="pending"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    before = list(hub.published)

    for _ in range(4):                                  # four flaps, nothing acked in between
        hub.connected = False
        hub.kw["on_disconnected"]()
        hub.connected = True
        hub.kw["on_connected"]()
        await r.link.tick()

    assert hub.published == before
    assert hub.attempts == 5 * 4 + 5                    # it ASKED every time; the hub said DUP


async def test_the_presentation_uses_the_current_liveness_after_a_reconnect(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    r.liveness.note_good("N1")                       # went online while the link was down
    hub.kw["on_disconnected"]()
    hub.kw["on_connected"]()

    await r.link.tick()

    assert [p[1] for p in hub.published if p[0].endswith("N1/_state")] == [b"offline", b"online"]


@pytest.mark.parametrize("bad", [OFFLINE, FULL, ERROR, BUSY])
async def test_a_hub_that_cannot_take_a_publish_mid_presentation_is_retried_next_tick(rig, bad):
    r = rig(nodes=StubNodes(node("n1"), node("n2")))
    hub = await r.up()
    hub.script.extend([None, None, bad])               # n1 state, n1 birth, then n2 state refused

    await r.link.tick()

    assert topics_of(hub) == ["N1/_state", "N1/_birth"] and r.link.view()["nodes"] == 1
    await r.link.tick()
    assert topics_of(hub) == ["N1/_state", "N1/_birth", "N2/_state", "N2/_birth"]
    assert r.link.view()["nodes"] == 2


async def test_on_disconnected_alone_forgets_what_was_presented(rig):
    r = rig(nodes=StubNodes(node("n1"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    assert r.link.view()["nodes"] == 2

    hub.kw["on_disconnected"]()

    assert r.link.view()["nodes"] == 0


async def test_on_connected_alone_makes_the_next_tick_present_everything_again(rig):
    r = rig(nodes=StubNodes(node("n1"), node("n2")))
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()

    hub.kw["on_connected"]()
    await r.link.tick()

    assert sorted(topics_of(hub)) == ["N1/_birth", "N1/_state", "N2/_birth", "N2/_state"]
    hub.published.clear()
    hub.ack_all()
    await r.link.tick()                                   # the flag was consumed
    assert hub.published == []


@pytest.mark.parametrize("bad", [OFFLINE, FULL, ERROR, BUSY])
async def test_a_refused_birth_keeps_the_node_unpresented_and_is_retried(rig, bad):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    hub.script.extend([None, bad])                        # state ok, birth refused

    await r.link.tick()
    assert topics_of(hub) == ["N1/_state"] and r.link.view()["nodes"] == 0
    await r.link.tick()

    assert topics_of(hub) == ["N1/_state", "N1/_birth"] and r.link.view()["nodes"] == 1


@pytest.mark.parametrize("bad", [OFFLINE, FULL, ERROR, BUSY])
async def test_a_refused_birth_or_claim_keeps_the_node_unpresented_until_it_goes_through(rig, bad):
    r = rig(nodes=StubNodes(node("n1", state="pending")))
    hub = await r.up()
    hub.script.extend([None, None, bad])                # state ok, birth ok, claim refused

    await r.link.tick()
    assert r.link.view()["nodes"] == 0 and not [t for t in hub.topics() if t.endswith("_claim")]
    await r.link.tick()

    assert hub.topics().count("acm/line_01/_claim") == 1 and r.link.view()["nodes"] == 1
    assert hub.topics().count("acm/line_01/N1/_state") == 1       # the DUP was accepted as done
    assert hub.topics().count("acm/line_01/N1/_birth") == 1


async def test_a_refused_state_change_is_announced_again_with_the_whole_node(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()
    r.liveness.note_good("N1")
    hub.script.append(OFFLINE)

    await r.link.tick()
    assert hub.published == [] and r.link.view()["nodes"] == 0
    await r.link.tick()

    assert [p[1] for p in hub.published if p[0].endswith("/_state")] == [b"online"]
    assert r.link.view()["nodes"] == 1


async def test_the_local_ip_is_cached_for_a_minute(rig):
    r = rig(nodes=StubNodes(node("n1"), node("n2"), node("n3")))
    hub = await r.up()
    await r.link.tick()
    assert len(r.ips) == 1

    r.nodes.nodes.append(node("n4"))
    r.clock.t += 30
    await r.link.tick()
    assert len(r.ips) == 1
    r.nodes.nodes.append(node("n5"))
    r.clock.t += 31
    await r.link.tick()

    assert len(r.ips) == 2


def test_local_ip_returns_the_socket_name_cut_to_45_chars_or_empty_on_oserror(monkeypatch):
    class Sock:
        fail = False

        def __init__(self, *a, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def connect(self, addr):
            assert addr[0] == "192.0.2.1"
            if Sock.fail:
                raise OSError("unreachable")

        def getsockname(self):
            return ("10.1.2.3", 5)

    monkeypatch.setattr(acm_hub_link.socket, "socket", Sock)
    assert local_ip() == "10.1.2.3"
    Sock.fail = True
    assert local_ip() == ""


async def test_view_reports_the_hub_status_the_presented_count_and_no_key(rig):
    r = rig(nodes=StubNodes(node("n1")))
    hub = await r.up()
    await r.link.tick()

    view = r.link.view()

    assert view == {"state": "connected", "error": "e!", "reconnects": 3,
                    "host": "hub.example.test", "nodes": 1}
    assert KEY not in json.dumps(view) and "wss://" not in json.dumps(view)


# ======================================================================
# 3. HubLink over the REAL AcmNodes
# ======================================================================
def seed(store):
    store.kv_set(KV_PREFIX, {"prefix": ""})
    store.acm_nodes_save(
        [("act", "act", "active", "created", 1.0, 1.0), ("pen", "pen", "pending", "", 0.0, 1.0),
         ("rev", "rev", "revoked", "created", 1.0, 1.0),
         ("rej", "rej", "rejected", "refused", 1.0, 1.0)],
        [(s, "Temp", "temp") for s in ("act", "pen", "rev", "rej")])


@pytest.fixture
def real_nodes(tmp_path):
    store = Store(tmp_path / "hub.db")
    seed(store)
    return store, AcmNodes(store)


async def test_blocked_nodes_get_nothing_and_the_claim_carries_only_the_secret_hash(rig, real_nodes):
    store, nodes = real_nodes
    r = rig(nodes=nodes)
    hub = await r.up()

    await r.link.tick()

    assert sorted(topics_of(hub)) == ["_claim", "act/_birth", "act/_state", "pen/_birth",
                                      "pen/_state"]
    secrets = store.kv_get(KV_SECRETS)
    claim = json.loads(body(hub, "/_claim")[1])
    assert claim["serial"] == "pen"
    assert claim["secret_sha256"] == hashlib.sha256(secrets["pen"].encode()).hexdigest()
    everything = b"".join(p[1] for p in hub.published).decode()
    assert not any(secret in everything for secret in secrets.values())
    assert json.loads(body(hub, "pen/_birth")[1])["config"] == {"source": "modbus"}
    assert r.births == [("act", "Temp"), ("pen", "Temp")]


async def test_a_node_that_turns_revoked_is_not_presented_on_the_next_connection(rig, real_nodes):
    store, nodes = real_nodes
    r = rig(nodes=nodes)
    hub = await r.up()
    await r.link.tick()
    hub.ack_all()
    hub.published.clear()

    nodes._nodes["act"].state = "revoked"
    hub.kw["on_disconnected"]()
    hub.kw["on_connected"]()
    await r.link.tick()

    assert sorted(topics_of(hub)) == ["_claim", "pen/_birth", "pen/_state"]


# ======================================================================
# 4. HubLink over the REAL AcmHub (scripted fake paho client, no socket)
# ======================================================================
async def test_over_the_real_hub_flaps_push_one_copy_and_an_acked_copy_is_pushed_again(
        rig, monkeypatch):
    client = FakeClient()

    def real_hub(code, key, url, loop=None, **kw):
        return AcmHub(code, key, url, loop, client_factory=lambda **k: client.build(**k), **kw)

    r = rig(factory=real_hub, nodes=StubNodes(node("n1", state="pending"), node("n2")))
    await r.link.tick()
    try:
        wait_for(lambda: "connect" in client.names(), what="connect()")
        client.deliver_connack(0)
        await asyncio.sleep(0.05)                        # on_connected hops to the loop
        await r.link.tick()
        first = list(client.published)
        topics = [p[0] for p in first]
        assert sorted(topics) == sorted(["acm/line_01/_state", "acm/line_01/N1/_state",
                                         "acm/line_01/N1/_birth", "acm/line_01/_claim",
                                         "acm/line_01/N2/_state", "acm/line_01/N2/_birth"])
        assert all(p[2] == 1 for p in first)
        assert dict((p[0], p[3]) for p in first)["acm/line_01/_claim"] is False

        for _ in range(3):                               # nothing acked: three flaps
            client.on_disconnect(client, None, 1)
            client.deliver_connack(0)
            await asyncio.sleep(0.05)
            await r.link.tick()
        assert client.published == first                 # not a single extra copy

        for mid in range(1, len(first) + 1):
            client.ack(mid)
        client.on_disconnect(client, None, 1)
        client.deliver_connack(0)
        await asyncio.sleep(0.05)
        await r.link.tick()
        assert sorted(p[0] for p in client.published[len(first):]) == sorted(topics)
    finally:
        await r.link.stop()
    assert not [t for t in threading.enumerate() if t.name == "acm-hub" and t.is_alive()]


# ======================================================================
# 5. AcmUplink: when the hub may exist, attach, stop
# ======================================================================
async def boot_active(world, reply=ACT):
    up = await world.boot()
    factory = Factory()
    up.link._hub_factory = factory
    world.hub.push("register", PEND)
    world.hub.push("status", reply)
    await world.tick(up)                                  # /register -> pending
    return up, factory


@pytest.fixture
async def world(tmp_path):
    w = World(tmp_path)
    yield w
    await w.close()


async def test_no_hub_is_created_while_the_edge_is_new_or_pending(world):
    up, factory = await boot_active(world)
    up.link._hub_factory = factory
    assert up.state == "pending" and up.hub_url == ""

    await up.link.tick()

    assert factory.calls == [] and up.hub_view()["state"] == "off"
    up2 = world.make()
    up2.link._hub_factory = factory
    await up2.link.tick()                                 # never started: state new
    assert up2.state == "new" and factory.calls == []


async def test_the_hub_is_created_when_the_edge_becomes_active_with_a_wss_url(world):
    up, factory = await boot_active(world)

    await world.tick(up)                                  # /status -> active
    await up.link.tick()

    assert up.state == "active" and up.hub_url == HUB
    assert factory.calls == [("line_01", KEY, HUB)]
    assert factory.events == [("new", HUB), ("start", HUB)]
    assert up.hub_view()["state"] == "connecting"
    assert KEY not in json.dumps(up.hub_view()) and KEY not in json.dumps(up.view())


async def test_an_edge_whose_odoo_hub_url_is_not_wss_gets_no_hub(world):
    from test_acm_enrol import ACT_WS
    up, factory = await boot_active(world, reply=ACT_WS)

    await world.tick(up)                                  # the poll is refused: no usable URL
    await up.link.tick()

    assert up.hub_url == "" and factory.calls == [] and up.link.hub is None


@pytest.mark.parametrize("terminal,state", [(REV, "revoked"), (REJ, "rejected"), (UNK, "new")],
                         ids=["revoked", "rejected", "unknown-to-odoo"])
async def test_the_hub_is_stopped_when_the_edge_stops_being_active(world, terminal, state):
    up, factory = await boot_active(world)
    await world.tick(up)
    await up.link.tick()
    hub = factory.hub
    assert up.state == "active" and hub.stop_threads == []

    world.hub.push("status", terminal)
    await world.tick(up)
    await up.link.tick()

    assert up.state == state and up.hub_url == ""
    assert hub.stop_threads and up.link.hub is None
    assert up.hub_view()["state"] == "off"
    assert factory.events[-1] == ("stop", HUB) and len(factory.calls) == 1   # nothing new started


async def test_the_hub_restarts_with_the_new_url_when_odoo_changes_it(world):
    up, factory = await boot_active(world)
    await world.tick(up)
    await up.link.tick()

    world.hub.push("status", R(dict(ACTIVE, mqtt={"url": URL2})))
    await world.tick(up)
    await up.link.tick()

    assert up.hub_url == URL2
    assert factory.events == [("new", HUB), ("start", HUB), ("stop", HUB), ("new", URL2),
                              ("start", URL2)]


async def test_stopping_the_uplink_stops_the_link_and_its_hub(world):
    up, factory = await boot_active(world)
    await world.tick(up)
    await up.link.tick()
    hub = factory.hub
    hub_task = up._hub_task
    assert hub_task is not None and not hub_task.done()

    await up.stop()

    assert hub.stop_threads and hub.stop_threads[0] != threading.get_ident()
    assert up.link.hub is None and up._hub_task is None and hub_task.done()
    assert up.hub_view()["state"] == "off"


async def test_stopping_the_uplink_logs_no_false_error_for_the_hub_loop(world, caplog):
    caplog.set_level(logging.DEBUG)
    up, factory = await boot_active(world)
    await world.tick(up)
    await asyncio.sleep(0.02)
    assert not up._hub_task.done()                        # the hub loop lives as long as the uplink

    await up.stop()
    await asyncio.sleep(0)

    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


async def test_a_hub_loop_that_ends_by_itself_is_logged_as_an_error(world, caplog):
    caplog.set_level(logging.DEBUG)
    up = await world.boot()

    up._stopping.set()                                    # every loop returns: "ending alone = error"
    await asyncio.wait({up._task, up._nodes_task, up._hub_task}, timeout=2)
    await asyncio.sleep(0)

    messages = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert "profile acm: vòng kết nối hub đã dừng bất thường" in messages


async def test_a_hub_loop_that_dies_with_an_exception_names_only_the_class(world, caplog,
                                                                         monkeypatch):
    async def boom(self, stopping):
        raise RuntimeError("secret-looking detail " + KEY)

    monkeypatch.setattr(HubLink, "run", boom)
    caplog.set_level(logging.DEBUG)
    up = await world.boot()

    await asyncio.wait({up._hub_task}, timeout=2)
    await asyncio.sleep(0)

    messages = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert "profile acm: vòng kết nối hub đã dừng bất thường: RuntimeError" in messages
    assert not [m for m in messages if KEY in m or "secret-looking" in m]


@pytest.mark.parametrize("state,url,code,expected", [
    ("new", "", "", None), ("pending", "", "", None), ("rejected", "", "", None),
    ("revoked", "", "line_01", None), ("active", "", "line_01", None),
    ("active", URL, "a/b", None), ("active", URL, "", None), ("active", URL, "x" * 65, None),
    ("active", URL, "line_01", ("line_01", URL))])
async def test_hub_target_only_for_an_active_edge_with_a_url_and_a_safe_code(world, state, url, code,
                                                                          expected):
    up = world.make()
    up._state, up._hub_url, up._code = state, url, code

    assert up._hub_target() == expected


async def test_default_link_of_the_uplink_has_no_hub_and_attach_wires_liveness_and_birth(world):
    up = world.make()
    rows = type("Rows", (), {"liveness": NodeLiveness()})()

    assert up.link.liveness is None and up.link.hub is None
    up.attach(rows=rows, birth_fn=lambda serial, ch: {"x": 1})
    assert up.link.liveness is rows.liveness and up.link.birth_fn("a", "b") == {"x": 1}
    other = lambda serial, ch: {}
    up.attach()
    assert up.link.liveness is rows.liveness and up.link.birth_fn("a", "b") == {"x": 1}
    up.attach(birth_fn=other)
    assert up.link.birth_fn is other and up.link.liveness is rows.liveness


@pytest.mark.real_hub
async def test_the_production_default_factory_is_the_real_acm_hub(world):
    up = world.make()

    assert up.link._hub_factory is AcmHub


async def test_every_other_test_gets_the_inert_hub_by_default(world):
    up = world.make()

    assert up.link._hub_factory is not AcmHub
    assert up.link._hub_factory(CODE, KEY, URL).connected is False


# ======================================================================
# 6. AcmNodes.hub_nodes()
# ======================================================================
def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


async def test_hub_nodes_lists_usable_nodes_sorted_with_the_hash_of_the_persisted_secret(tmp_path):
    store = Store(tmp_path / "n.db")
    store.kv_set(KV_PREFIX, {"prefix": ""})
    store.acm_nodes_save(
        [("zeta", "zeta", "active", "created", 1.0, 1.0), ("pen", "pen", "pending", "", 0.0, 1.0),
         ("rev", "rev", "revoked", "created", 1.0, 1.0),
         ("rej", "rej", "rejected", "refused", 1.0, 1.0),
         ("odd", "odd", "banana", "", 0.0, 1.0), ("alpha", "alpha", "active", "", 0.0, 1.0)],
        [("zeta", "Temp", "temp"), ("pen", "Pressure", "pressure"), ("rev", "T", "t"),
         ("rej", "T", "t"), ("odd", "T", "t"), ("alpha", "B", "b"), ("alpha", "A", "a")])
    nodes = AcmNodes(store)

    result = nodes.hub_nodes()

    assert [n["acm_serial"] for n in result] == ["alpha", "odd", "pen", "zeta"]
    secrets = store.kv_get(KV_SECRETS)
    for n in result:
        assert set(n) == {"acm_serial", "serial", "name", "state", "channel", "secret_sha256"}
        assert n["secret_sha256"] == sha(secrets[n["acm_serial"]]) and HEX64.match(n["secret_sha256"])
        assert n["serial"] == n["acm_serial"] == n["name"]
    assert {n["acm_serial"]: n["state"] for n in result} == {
        "alpha": "active", "odd": "banana", "pen": "pending", "zeta": "active"}
    assert {n["acm_serial"]: n["channel"] for n in result}["pen"] == "Pressure"
    assert all(s not in repr(result) for s in secrets.values())          # the hash only


async def test_hub_nodes_keeps_the_edge_serial_apart_from_the_prefixed_odoo_serial(tmp_path):
    store = Store(tmp_path / "n.db")
    store.kv_set(KV_PREFIX, {"prefix": "P-"})
    store.acm_nodes_save([("dev", "P-dev", "active", "", 0.0, 1.0)], [("dev", "Temp", "temp")])

    [one] = AcmNodes(store).hub_nodes()

    assert (one["acm_serial"], one["serial"], one["name"], one["channel"]) == (
        "P-dev", "dev", "dev", "Temp")
    assert one["secret_sha256"] == sha(store.kv_get(KV_SECRETS)["P-dev"])


async def test_hub_nodes_secrets_are_stable_across_calls_and_a_fresh_instance(tmp_path):
    store = Store(tmp_path / "n.db")
    seed(store)
    first = AcmNodes(store).hub_nodes()
    second = AcmNodes(store).hub_nodes()

    assert first == second and len(first) == 2
    again = AcmNodes(store)
    assert again.hub_nodes() == again.hub_nodes() == first


async def test_hub_nodes_assigns_a_serial_to_a_node_seen_only_in_ram(tmp_path):
    store = Store(tmp_path / "n.db")
    nodes = AcmNodes(store)
    nodes.observe("dev-1", "Temp 1")

    result = nodes.hub_nodes()

    assert [(n["acm_serial"], n["serial"], n["state"], n["channel"]) for n in result] == [
        ("dev-1", "dev-1", "pending", "Temp 1")]
    assert sha(store.kv_get(KV_SECRETS)["dev-1"]) == result[0]["secret_sha256"]


async def test_hub_nodes_is_empty_without_nodes_but_none_when_the_store_could_not_be_read(tmp_path):
    # `[]` = nothing to announce; `None` = prepare() is not ready (HubLink waits, see section 8)
    assert AcmNodes(Store(tmp_path / "empty.db")).hub_nodes() == []

    store = Store(tmp_path / "bad.db")
    seed(store)
    store.acm_nodes_load = lambda: (_ for _ in ()).throw(RuntimeError("disk I/O error"))
    broken = AcmNodes(store)

    assert broken.load_error is True and broken.hub_nodes() is None


async def test_hub_nodes_is_none_when_a_secret_cannot_be_persisted(tmp_path, monkeypatch):
    store = Store(tmp_path / "n.db")
    seed(store)
    nodes = AcmNodes(store)
    monkeypatch.setattr(store, "kv_set", lambda *a, **k: (_ for _ in ()).throw(OSError("full")))

    assert nodes.hub_nodes() is None


async def test_hub_nodes_leaves_out_a_node_without_an_odoo_serial(tmp_path):
    store = Store(tmp_path / "n.db")
    store.kv_set(KV_PREFIX, {"prefix": ""})
    store.acm_nodes_save([("ok", "ok", "active", "", 0.0, 1.0),
                          ("bad", "", "invalid", "invalid", 0.0, 1.0)],
                         [("ok", "T", "t"), ("bad", "T", "t")])

    assert [n["acm_serial"] for n in AcmNodes(store).hub_nodes()] == ["ok"]


# ======================================================================
# 7. EdgeAgent wiring and /ops
# ======================================================================
async def test_the_agent_attaches_liveness_and_the_birth_config_to_the_acm_uplink(tmp_path,
                                                                                  monkeypatch):
    agent, started, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        assert agent.acm.link.liveness is agent.acm_rows.liveness
        assert agent.acm.link.birth_fn == agent._acm_birth_config
    finally:
        await agent.odoo.aclose()


async def test_the_other_profiles_have_no_acm_uplink_to_attach_to(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "pcm", monkeypatch)
    try:
        assert agent.acm is None and agent.acm_rows is None
    finally:
        await agent.odoo.aclose()


async def test_birth_config_is_the_source_kind_of_the_driver_or_node(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        seen = []

        def driver_for_channel(serial, ch):
            seen.append((serial, ch))
            return {"S1": type("D", (), {"kind": "modbus"})(), "S2": object(), "S3": None}.get(serial)

        monkeypatch.setattr(agent.manager, "driver_for_channel", driver_for_channel)

        assert agent._acm_birth_config("S1", "temp") == {"source": "modbus"}
        assert agent._acm_birth_config("S2", "temp") == {"source": "node"}     # driver without kind
        assert agent._acm_birth_config("S3", "temp") == {"source": "node"}     # node pushes itself
        assert agent._acm_birth_config("S1", "") == {"source": "node"}         # no channel: no lookup
        assert seen == [("S1", "temp"), ("S2", "temp"), ("S3", "temp")]
    finally:
        await agent.odoo.aclose()


async def test_ops_state_carries_the_hub_view_with_the_host_and_no_key(make_rig):
    rig = make_rig("acm")
    await rig.enrol(ACT)
    await rig.up.link.tick()                               # active: the (inert) hub exists

    resp = rig.client.get("/ops/api/state")

    hub = resp.json()["acm"]["hub"]
    assert hub == rig.up.hub_view()
    assert set(hub) == {"state", "error", "reconnects", "host", "nodes"}
    assert hub["state"] == "connecting" and hub["host"] == "hub.example.test"
    assert KEY not in resp.text and "/hub/mqtt" not in json.dumps(hub)


async def test_ops_state_hub_is_off_while_the_edge_is_pending(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)

    hub = rig.client.get("/ops/api/state").json()["acm"]["hub"]

    assert hub == {"state": "off", "error": "", "reconnects": 0, "host": "", "nodes": 0}


async def test_ops_state_has_no_acm_hub_for_the_other_profiles(make_rig):
    rig = make_rig("pcm")

    assert rig.client.get("/ops/api/state").json()["acm"] is None


async def test_drawacm_shows_the_three_hub_cards_through_textcontent_only(make_rig):
    source = drawacm_source()

    for field in ("a.hub.state", "a.hub.error", "a.hub.reconnects"):
        assert field in source, field
    for label in ("Hub MQTT", "Lỗi hub", "Hub nối lại (lần)"):
        assert label in source, label
    assert "textContent" in source
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(",
                   "new Function", "setAttribute"):
        assert banned not in source, banned
    assert ops_api.PAGE.count("s.acm") == 1


async def test_a_hostile_hub_error_text_reaches_the_page_only_as_json(make_rig):
    rig = make_rig("acm")
    await rig.enrol(ACT)
    await rig.up.link.tick()
    evil = '<script>alert(1)</script>"\''
    rig.up.link.hub.status = lambda: {"state": "error", "error": evil, "reconnects": 1,
                                      "host": "h"}

    resp = rig.client.get("/ops/api/state")

    assert resp.json()["acm"]["hub"]["error"] == evil
    assert evil not in rig.client.get("/ops").text
