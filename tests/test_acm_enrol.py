# -*- coding: utf-8 -*-
"""Tests for the AcmUplink enrolment loop (plan acm-edge-upgrade, step 7b): the state machine
new -> pending -> active/rejected/revoked, REGISTER-ONCE, the 360 s floor between two /register
requests (Odoo's bucket is 10/hour/IP, shared by every edge behind nginx), the kv `acm_state`
record and the loop itself.

Every request goes through httpx.MockTransport (AcmClient(transport=...)); the clock is a fake
wall clock and the jitter a deterministic function, so no test sleeps longer than a few tens of
ms and no real socket is opened (conftest._no_real_network fails a test that touches one).

`rand(a, b)` must only be called through `self._rand(*_JITTER_TUPLE)`: Rand records every call
and the tests pin which tuples may appear."""
import asyncio
import hashlib
import json
import logging
import random
import sqlite3
import time
from collections import deque

import httpx
import pytest

import edge_collector.acm_identity as acm_identity
from edge_collector.acm_client import AcmClient, ERR_HUB_URL, ERR_NOT_ACTIVE
from edge_collector import acm_uplink as acm_uplink_module
from edge_collector.acm_uplink import (
    AcmUplink, CONFIG_RECHECK_S, KV_STATE, LOOP_ERROR_SLEEP_S, LOOP_MIN_SLEEP_S,
    REGISTER_MIN_GAP_S)
from edge_collector.config import settings
from edge_collector.store import Store

pytestmark = pytest.mark.anyio

KEY = "deadbeef" * 8
KEY_SHA = hashlib.sha256(KEY.encode()).hexdigest()
BASE = "https://odoo.test"
HUB = "wss://hub.example.test/hub/mqtt"
LOGGERS = ("edge.acm_client", "edge.acm_identity", "edge.acm_uplink")
T0 = 1_800_000_000.0
REAL_LOOP = AcmUplink._enrol_loop            # captured BEFORE any fixture patches it

LINE = {"name": "Line 1", "note": ""}
PENDING = dict(LINE, status="pending", code="")
ACTIVE = dict(LINE, status="active", code="line_01", mqtt={"url": HUB})
ACTIVE_WS = dict(LINE, status="active", code="line_01", mqtt={"url": "ws://hub.example.test/mqtt"})
REJECTED = dict(LINE, status="rejected", code="", note="not our edge")
REVOKED = dict(LINE, status="revoked", code="line_01")


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    settings.acm_url = BASE
    settings.acm_name = "Line 1 edge"
    settings.acm_contact = "ops@example.test"
    settings.edge_name = ""
    settings.edge_code = "EDGE-ABCD1234"
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "mid-123")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "192.168.1.5")
    monkeypatch.setattr("socket.gethostname", lambda: "edge-host")
    monkeypatch.setattr(acm_identity.secrets, "token_hex", lambda n=None: KEY)


@pytest.fixture(autouse=True)
def _idle_loop(monkeypatch):
    """By default start() does NOT run the real loop: tests call `await up.step()` by hand.
    The loop tests put REAL_LOOP back."""
    async def idle(self):
        await self._stopping.wait()

    monkeypatch.setattr(AcmUplink, "_enrol_loop", idle)


@pytest.fixture
def acm_logs(caplog):
    for name in LOGGERS:
        caplog.set_level(logging.DEBUG, logger=name)
    return caplog


def acm_records(caplog):
    return [r for r in caplog.records if r.name.startswith("edge.acm")]


def log_blob(caplog):
    fmt = logging.Formatter()
    parts = []
    for r in acm_records(caplog):
        parts += [r.getMessage(), repr(r.args), str(r.exc_text)]
        if r.exc_info:
            parts.append(fmt.formatException(r.exc_info))
    return "\n".join(parts)


# ----------------------------------------------------------------------
# fakes
# ----------------------------------------------------------------------
class Clock:
    def __init__(self, t=T0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class Rand:
    """mode: one = 1.0 | lo = lower bound | hi = upper bound | callable(a, b)."""

    def __init__(self, mode="one"):
        self.mode = mode
        self.calls = []

    def __call__(self, a, b):
        self.calls.append((a, b))
        if callable(self.mode):
            return self.mode(a, b)
        return {"one": 1.0, "lo": a, "hi": b}[self.mode]


def near(x):
    """Seconds derived from a 1.8e9 timestamp carry ~2.4e-7 of float noise."""
    return pytest.approx(x, rel=1e-6, abs=1e-3)


def R(result, status=200, headers=None):
    return lambda request: httpx.Response(
        status, json={"jsonrpc": "2.0", "id": 1, "result": result}, headers=headers)


def HTTP(status, headers=None, text=""):
    return lambda request: httpx.Response(status, headers=headers, text=text)


def RAISE(exc):
    def reply(request):
        raise exc
    return reply


def REFUSE(error):
    return R({"ok": False, "error": error})


PEND, ACT, ACT_WS = R(PENDING), R(ACTIVE), R(ACTIVE_WS)
REJ, REV = R(REJECTED), R(REVOKED)
UNK = REFUSE("unknown")
CONN = RAISE(httpx.ConnectError("boom"))
GARBAGE = HTTP(200, text="<html>not json</html>")


def RPC_ERR(request):
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": 1}})


class Hub:
    """Fake Odoo V2: records (time, route) and answers from a queue, else from `default`."""

    def __init__(self, clock):
        self.clock = clock
        self.calls = []
        self.requests = []
        self.queue = {"register": deque(), "status": deque()}
        self.default = {"register": PEND, "status": PEND}

    def __call__(self, request):
        name = request.url.path.rsplit("/", 1)[1]
        self.calls.append((self.clock(), name))
        self.requests.append(request)
        queue = self.queue[name]
        reply = queue.popleft() if queue else self.default[name]
        return reply(request)

    def push(self, name, *replies):
        self.queue[name].extend(replies)

    def times(self, name):
        return [t for t, n in self.calls if n == name]

    def names(self):
        return [n for _, n in self.calls]


class World:
    def __init__(self, tmp_path, rand="one"):
        self.clock = Clock()
        self.hub = Hub(self.clock)
        self.rand = Rand(rand)
        self.store = Store(tmp_path / "acm.db")
        self.ups = []

    def make(self, **kw):
        store = kw.pop("store", self.store)
        kw.setdefault("clock", self.clock)
        kw.setdefault("rand", self.rand)
        up = AcmUplink(
            store, client_factory=lambda: AcmClient(transport=httpx.MockTransport(self.hub)), **kw)
        self.ups.append(up)
        return up

    async def boot(self, **kw):
        up = self.make(**kw)
        await up.start()
        return up

    async def tick(self, up, advance=True):
        """One loop iteration: step(), then (optionally) let the clock run `delay` seconds."""
        delay = await up.step()
        if advance:
            self.clock.advance(delay)
        return delay

    async def ticks(self, up, n):
        return [await self.tick(up) for _ in range(n)]

    async def register_when_allowed(self, up):
        """Step (advancing the clock by each returned wait) until a /register was sent; returns
        the delay that register step returned (the clock is NOT advanced by it)."""
        while True:
            before = len(self.hub.times("register"))
            delay = await up.step()
            if len(self.hub.times("register")) > before:
                return delay
            self.clock.advance(delay)

    async def close(self):
        for up in self.ups:
            await up.stop()


@pytest.fixture
async def world(tmp_path):
    w = World(tmp_path)
    yield w
    await w.close()


def persisted(world):
    return world.store.kv_get(KV_STATE)


def no_secret(text):
    return KEY not in text and KEY_SHA not in text


def enrol_status(up):
    """The enrolment part of `AcmUplink.status()`: once the loop runs (step 16a) the public status also
    carries counters; those are pinned in test_acm_drain_replay.py."""
    st = up.status()
    return {k: st[k] for k in ("state", "enrol") if k in st}


async def registered(world):
    """Boot + the register step (default reply: pending). The clock has advanced by its delay."""
    up = await world.boot()
    await world.tick(up)
    return up


# ======================================================================
# 1. happy path
# ======================================================================
@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.9), ("hi", 1.1)])
async def test_happy_path_new_pending_active_revoked(tmp_path, mode, factor):
    w = World(tmp_path, rand=mode)
    up = await w.boot()
    assert (up.state, up.hub_url) == ("new", "")

    # register ok(pending) -> 10 s -> /status pending: 20, 40, 60, 60, 60
    w.hub.push("status", *[PEND] * 5)
    delays = []
    for _ in range(6):
        delays.append(await w.tick(up))
        assert up.state == "pending" and up.hub_url == "" and up.view()["state"] == "pending"
    assert delays == pytest.approx([f * factor for f in (10, 20, 40, 60, 60, 60)])
    assert w.hub.names() == ["register"] + ["status"] * 5

    # the admin approves: hub_url exists only while active
    w.hub.push("status", ACT)
    assert await w.tick(up) == pytest.approx(60 * factor)
    assert up.state == "active" and up.hub_url == HUB
    assert (up.view()["code"], up.view()["name"]) == ("line_01", "Line 1")
    assert persisted(w)["hub_url"] == HUB

    # revoked: polls every 300 s, no hub_url, never registers again
    w.hub.push("status", REV, REV, REV)
    for _ in range(3):
        assert await w.tick(up) == pytest.approx(300 * factor)
        assert up.state == "revoked" and up.hub_url == ""
    assert persisted(w)["hub_url"] == "" and persisted(w)["state"] == "revoked"
    assert w.hub.names().count("register") == 1
    await w.close()


@pytest.mark.parametrize("reply,state", [(REJ, "rejected"), (REV, "revoked")])
async def test_terminal_state_polls_every_300s_with_empty_hub_url(world, reply, state):
    world.hub.push("register", reply)
    up = await world.boot()

    assert await world.tick(up) == 300.0                   # /register answers the final state
    assert (up.state, up.hub_url) == (state, "")
    world.hub.push("status", reply, reply, reply)
    for _ in range(3):
        assert await world.tick(up) == 300.0
        assert (up.state, up.hub_url) == (state, "")
    assert world.hub.names() == ["register", "status", "status", "status"]


async def test_view_never_contains_the_key_and_check_code_is_the_identitys(world):
    up = await world.boot()
    world.hub.push("status", ACT)
    await world.ticks(up, 2)

    view = up.view()

    assert set(view) == {"state", "check_code", "code", "name", "note", "error", "next_attempt_s"}
    assert view["check_code"] == up.identity.check_code and view["check_code"]
    assert no_secret(json.dumps(view)) and no_secret(json.dumps(up.status()))
    assert no_secret(json.dumps(persisted(world)))
    assert "hub.example" not in json.dumps(up.status())


async def test_status_and_view_shapes_before_and_after_start(tmp_path, monkeypatch):
    w = World(tmp_path)
    settings.acm_url = ""
    up = w.make()
    assert up.status() == {"state": "disabled"}
    await up.start()
    assert up.status() == {"state": "disabled"}
    assert up.view()["state"] == "disabled" and up.view()["check_code"] == ""

    settings.acm_url = BASE                                # URL set, NOT started: no `enrol` key
    up = w.make()
    assert up.status() == {"state": "configured"} and up.view()["state"] == "disabled"

    await up.start()                                       # started: configured + enrol (+ counters, 16a)
    assert enrol_status(up) == {"state": "configured", "enrol": "new"}
    seen = []

    def probe(request):                                    # while /register is in flight
        seen.append((up.state, enrol_status(up), up.view()["state"]))
        return PEND(request)

    w.hub.push("register", probe)
    await up.step()
    assert seen == [("registering", {"state": "configured", "enrol": "registering"},
                     "registering")]
    assert enrol_status(up) == {"state": "configured", "enrol": "pending"}

    bad = Store(tmp_path / "bad.db")                       # identity cannot be persisted: error

    def boom(key, value):
        raise OSError("disk full")

    monkeypatch.setattr(bad, "kv_set", boom)
    broken = w.make(store=bad)
    await broken.start()
    assert broken.status() == {"state": "error"} and broken.view()["state"] == "error"
    await w.close()


# ======================================================================
# 2. REGISTER-ONCE and the 360 s floor
# ======================================================================
async def test_registered_machine_never_calls_register_whatever_the_status_outcomes(world):
    up = await world.boot()
    outcomes = [PEND, CONN, GARBAGE, REFUSE("invalid key"), HTTP(500), HTTP(429), ACT, RPC_ERR,
                REFUSE("busy"), ACT_WS, REV, REJ, PEND, HTTP(403), REFUSE(ERR_NOT_ACTIVE)] * 3
    world.hub.push("status", *outcomes)

    await world.tick(up)                                   # the one register
    for _ in outcomes:
        await world.tick(up)

    assert world.hub.names() == ["register"] + ["status"] * len(outcomes)


async def test_unknown_resets_state_then_reregisters_only_after_the_floor(world):
    world.hub.push("register", R(dict(ACTIVE, name="N", note="Q")))
    up = await world.boot()
    await world.tick(up, advance=False)                    # register: active at once
    assert (up.state, up.hub_url, up.view()["code"]) == ("active", HUB, "line_01")
    world.clock.advance(10)
    world.hub.push("status", UNK)

    assert await world.tick(up, advance=False) == 1.0      # /status -> unknown

    assert (up.state, up.hub_url) == ("new", "")
    view = up.view()
    assert (view["code"], view["name"], view["note"], view["error"]) == ("", "", "", "unknown")
    saved = persisted(world)
    assert saved["registered"] is False and saved["state"] == "new"
    assert (saved["code"], saved["name"], saved["note"], saved["hub_url"]) == ("", "", "", "")
    # re-register waits for last_register + 360, whatever the loop does meanwhile
    world.clock.advance(1)
    assert await up.step() == near(REGISTER_MIN_GAP_S - 11)
    world.clock.t = T0 + REGISTER_MIN_GAP_S - 0.001
    assert await up.step() == near(0.001)
    assert world.hub.names() == ["register", "status"]
    world.clock.t = T0 + REGISTER_MIN_GAP_S
    await up.step()
    assert world.hub.times("register") == [T0, T0 + REGISTER_MIN_GAP_S]


FAILURES = [
    ("conn", CONN, 360), ("500", HTTP(500), 360),
    ("503-ra0", HTTP(503, {"Retry-After": "0"}), 360),
    ("500-ra-neg", HTTP(500, {"Retry-After": "-5"}), 360),
    ("503-ra-nan", HTTP(503, {"Retry-After": "nan"}), 360),
    ("502-ra900", HTTP(502, {"Retry-After": "900"}), 900),
    ("429-ra0", HTTP(429, {"Retry-After": "0"}), 600), ("429", HTTP(429), 600),
    ("429-ra600", HTTP(429, {"Retry-After": "600"}), 600),
    ("429-ra3600", HTTP(429, {"Retry-After": "3600"}), 3600),
    ("429-ra7200", HTTP(429, {"Retry-After": "7200"}), 3600),       # the client caps it at 3600
    ("403", HTTP(403), 600), ("403-ra3600", HTTP(403, {"Retry-After": "3600"}), 3600),
    ("busy", REFUSE("busy"), 600),
    ("too-many", REFUSE("too many requests, try again later"), 600),
    ("invalid-name", REFUSE("invalid name"), 360),
    ("invalid-contact", REFUSE("invalid contact"), 360),
    ("invalid-machine", REFUSE("invalid machine field: hostname"), 360),
    ("garbage", GARBAGE, 360), ("rpc-error", RPC_ERR, 360), ("404", HTTP(404), 360),
    ("unknown-on-register", UNK, 360), ("no-result", R(None), 360),
    ("bad-status", R({"status": "zzz"}), 360), ("odd-error", REFUSE("weird"), 360)]


@pytest.mark.parametrize("reply,wait", [c[1:] for c in FAILURES], ids=[c[0] for c in FAILURES])
async def test_register_failure_waits_at_least_the_table_value_and_sends_nothing_before(
        world, reply, wait):
    world.hub.push("register", reply)
    up = await world.boot()

    assert await up.step() == near(wait)

    assert up.view()["error"] and up.state == "new" and no_secret(up.view()["error"])
    saved = persisted(world)
    assert saved["registered"] is False and saved["register_fails"] == 1
    assert saved["last_register_ts"] == T0 and saved["next_register_ts"] == near(T0 + wait)
    assert await up.step() == near(wait)                   # straight away: nothing sent
    world.clock.t = T0 + wait - 0.5
    assert await up.step() == near(0.5)
    assert world.hub.names() == ["register"]
    world.clock.t = T0 + wait                              # exactly at the mark: allowed
    await up.step()
    times = world.hub.times("register")
    assert len(times) == 2 and times[1] - times[0] >= REGISTER_MIN_GAP_S


@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 1.0), ("hi", 1.2)])
async def test_register_backoff_doubles_to_the_cap_and_never_goes_below_the_floor(
        tmp_path, mode, factor):
    w = World(tmp_path, rand=mode)
    w.hub.default["register"] = HTTP(500)
    up = await w.boot()

    delays = await w.ticks(up, 8)

    # Round 3 (rolling-hour cap, max 3 /register per 3600 s): the backoff ladder is 360f, 720f,
    # 1440f, 2880f, 3600f... but the 4th register would fall at (360+720+1440)f = 2520f < 3600, i.e.
    # inside the hour of the first one, so the CAP holds it until the oldest mark (t=0) leaves the
    # window: that tick (at t=2520f) sends nothing and returns 3600 - 2520f. The 4th goes out at
    # t=3600 and the ladder carries on from fail #4 (2880f), then 3600f.
    assert delays == pytest.approx([360 * factor, 720 * factor, 1440 * factor,
                                    3600 - 2520 * factor,          # cap hold, no request
                                    2880 * factor, 3600 * factor, 3600 * factor, 3600 * factor])
    times = w.hub.times("register")
    assert len(times) == 7                                          # 8 ticks, one was the cap hold
    gaps = [b - a for a, b in zip(times, times[1:])]
    assert gaps == pytest.approx([360 * factor, 720 * factor, 3600 - 1080 * factor, 2880 * factor,
                                  3600 * factor, 3600 * factor])
    assert min(gaps) >= REGISTER_MIN_GAP_S
    assert w.rand.calls and set(w.rand.calls) == {(1.0, 1.2)}      # only scales UP, never below
    assert persisted(w)["register_fails"] == 7                      # the hold is not an attempt
    await w.close()


async def test_register_failure_counter_resets_after_an_ok_register(world):
    world.hub.push("register", HTTP(500), HTTP(500), HTTP(500), PEND, HTTP(500))
    up = await world.boot()
    assert await world.ticks(up, 3) == [360, 720, 1440]
    # Round 3: the 4th register would be at t=2520, the cap (3 per hour) holds it until t=3600.
    assert await world.tick(up) == 1080 and world.hub.names().count("register") == 3
    await world.tick(up)                                   # the 4th register succeeds (t=3600)
    assert world.hub.names().count("register") == 4
    assert persisted(world)["register_fails"] == 0
    world.hub.push("status", UNK)
    await world.tick(up)                                   # unknown (streak 1)

    delay = await world.register_when_allowed(up)          # the 5th register fails

    assert delay == 360 and persisted(world)["register_fails"] == 1
    assert up.view()["error"] == "http 500"


async def test_config_kind_sends_nothing_does_not_penalise_and_returns_30s(world):
    up = await world.boot()
    settings.acm_url = ""                                  # broken after start

    for _ in range(3):
        assert await up.step() == CONFIG_RECHECK_S
    assert world.hub.calls == []
    saved = persisted(world)
    assert saved["next_register_ts"] == T0 and saved["register_fails"] == 0
    assert "EDGE_ACM_URL" in up.view()["error"]
    settings.acm_url = BASE                                # fixed: registers AT ONCE, no clock needed
    await up.step()
    assert world.hub.names() == ["register"] and up.state == "pending"


async def test_config_kind_on_poll_sends_nothing_and_keeps_state(world):
    up = await registered(world)
    sent = len(world.hub.calls)
    settings.acm_url = ""

    assert await up.step() == CONFIG_RECHECK_S

    assert len(world.hub.calls) == sent and up.state == "pending"
    settings.acm_url = BASE
    await up.step()
    assert world.hub.names()[-1] == "status"


REGISTER_OUTCOMES = [PEND, ACT, REJ, CONN, HTTP(429, {"Retry-After": "0"}), HTTP(403),
                     HTTP(503), REFUSE("busy"), REFUSE("invalid name"), GARBAGE, UNK, RPC_ERR,
                     RAISE(asyncio.CancelledError())]
STATUS_OUTCOMES = [PEND, PEND, ACT, ACT_WS, REJ, REV, UNK, UNK, UNK, CONN, HTTP(500), GARBAGE,
                   REFUSE("invalid key"), REFUSE(ERR_NOT_ACTIVE), HTTP(429), REFUSE("busy")]


@pytest.mark.parametrize("seed", range(10))
async def test_two_register_requests_are_never_closer_than_360s_for_any_outcome_sequence(
        tmp_path, seed):
    rng = random.Random(seed)
    w = World(tmp_path, rand=rng.uniform)
    w.hub.default["register"] = lambda request: rng.choice(REGISTER_OUTCOMES)(request)
    w.hub.default["status"] = lambda request: rng.choice(STATUS_OUTCOMES)(request)
    up = await w.boot()
    for _ in range(400):
        try:
            delay = await up.step()
        except asyncio.CancelledError:                      # cancelled mid-flight = crash/restart
            await up.stop()
            up = await w.boot()
            continue
        w.clock.advance(rng.choice([0.0, delay, delay, delay, delay / 2, 1.0, delay + 5]))
        if rng.random() < 0.04:                             # process restart
            await up.stop()
            up = await w.boot()
    times = w.hub.times("register")

    gaps = [b - a for a, b in zip(times, times[1:])]
    assert len(times) >= 5, "the scenario must really register many times (seed %d)" % seed
    assert all(g >= REGISTER_MIN_GAP_S - 1e-6 for g in gaps), (seed, min(gaps))
    for i, t in enumerate(times):                           # <= 10 per hour, sliding window
        assert len([x for x in times[i:] if x < t + 3600]) <= 10
    await w.close()


# ======================================================================
# 3. restart storm
# ======================================================================
@pytest.mark.parametrize("first", [
    CONN, GARBAGE, REFUSE("invalid name"), HTTP(500), RAISE(asyncio.CancelledError())],
    ids=["transient", "failed", "refused", "500", "cancelled-mid-flight"])
async def test_restarts_after_a_register_attempt_send_no_second_register_before_360s(
        world, first):
    world.hub.push("register", first)
    up = await world.boot()
    try:
        await up.step()
    except asyncio.CancelledError:
        pass
    assert world.hub.names() == ["register"]

    for dt in (0, 10, 100, 359.9):
        await up.stop()
        world.clock.t = T0 + dt
        up = await world.boot()                             # a restart
        assert await up.step() == near(REGISTER_MIN_GAP_S - dt)
        assert world.hub.names() == ["register"], dt

    await up.stop()
    world.clock.t = T0 + 360
    up = await world.boot()
    await up.step()
    assert world.hub.names() == ["register", "register"]


async def test_floor_is_persisted_in_kv_before_the_register_request_is_sent(world):
    seen = []

    def probe(request):
        seen.append(persisted(world))
        return PEND(request)

    world.hub.push("register", probe)
    up = await world.boot()

    await up.step()

    (before,) = seen
    assert before["registered"] is False
    assert before["last_register_ts"] == T0
    assert before["next_register_ts"] == T0 + REGISTER_MIN_GAP_S


async def test_restart_with_persisted_registered_state_resumes_polling_without_register(world):
    world.hub.push("register", ACT)
    world.hub.default["status"] = ACT
    up = await world.boot()
    await world.tick(up)
    await up.stop()

    for _ in range(3):                                      # several restarts in a row
        world.clock.advance(5)
        up = await world.boot()
        assert (up.state, up.hub_url, up.view()["code"]) == ("active", HUB, "line_01")
        await up.step()
        await up.stop()

    assert world.hub.names() == ["register", "status", "status", "status"]


@pytest.mark.parametrize("exc", [
    sqlite3.OperationalError("disk full"), OSError("disk full"), sqlite3.DatabaseError("x")],
    ids=lambda e: type(e).__name__)
async def test_persist_failure_before_register_sends_nothing_and_waits_the_floor(
        world, exc, acm_logs):
    up = await world.boot()
    failing = [True]
    real = world.store.kv_set

    def kv_set(key, value):
        if failing[0]:
            raise exc
        return real(key, value)

    world.store.kv_set = kv_set

    assert await up.step() == REGISTER_MIN_GAP_S

    assert world.hub.calls == []
    assert up.view()["error"] == "state not persisted" and up.state == "new"
    assert await up.step() == near(REGISTER_MIN_GAP_S)     # memory keeps the 360 s floor too
    world.clock.advance(REGISTER_MIN_GAP_S)
    assert await up.step() == REGISTER_MIN_GAP_S           # still failing -> still nothing sent
    assert world.hub.calls == []
    failing[0] = False                                      # the disk recovers
    world.clock.advance(REGISTER_MIN_GAP_S)
    await up.step()
    assert world.hub.names() == ["register"]
    blob = log_blob(acm_logs)
    assert no_secret(blob) and "disk full" not in blob


async def test_persist_failure_after_the_register_request_does_not_raise(world):
    up = await world.boot()
    real = world.store.kv_set
    count = [0]

    def kv_set(key, value):
        count[0] += 1
        if count[0] > 1:
            raise sqlite3.OperationalError("disk full")
        return real(key, value)

    world.store.kv_set = kv_set

    assert await up.step() == 10.0                          # does NOT raise
    assert up.state == "pending" and world.hub.names() == ["register"]

    await up.stop()                                         # restart: only the pre-send floor remains
    world.clock.advance(60)
    again = await world.boot()
    assert await again.step() == near(REGISTER_MIN_GAP_S - 60)
    assert world.hub.names() == ["register"]


# ======================================================================
# 4. kv hardening (_load_state)
# ======================================================================
SAFE = {"registered": False, "state": "new", "code": "", "name": "", "note": "", "hub_url": "",
        "last_register_ts": 0.0, "next_register_ts": 0.0, "register_times": [],
        "register_fails": 0, "unknown_streak": 0}
GOOD = {"registered": True, "state": "active", "code": "line_01", "name": "Line 1", "note": "n",
        "hub_url": HUB, "last_register_ts": T0 - 100, "next_register_ts": T0 + 260,
        "register_times": [T0 - 100], "register_fails": 2, "unknown_streak": 1}


def with_(**over):
    return dict(GOOD, **over)


async def load(world, raw):
    world.store.kv_set(KV_STATE, raw)
    return await world.boot()


async def test_load_state_good_value_round_trips(world):
    up = await load(world, GOOD)
    assert up._snapshot() == GOOD
    assert (up.state, up.hub_url) == ("active", HUB)


@pytest.mark.parametrize("raw", ["garbage", "", "null", "[1]", 5, 1.5, [1, 2], [], True, False,
                                 None, {}, {"x": 1}, {"registered": "true", "state": "active"}],
                         ids=repr)
async def test_load_state_non_dict_or_empty_falls_back_to_safe_defaults(world, raw):
    up = await load(world, raw)                             # does not raise
    assert up._snapshot() == SAFE
    assert up.state == "new" and up.hub_url == ""


@pytest.mark.parametrize("registered,state,expect", [
    (True, "pending", True), (True, "active", True), (True, "rejected", True),
    (True, "revoked", True), (True, "new", False), (True, "registering", False),
    (True, "bogus", False), (True, "", False), (True, None, False), (True, 5, False),
    (True, 1.5, False), (True, True, False), (False, "active", False), (1, "active", False),
    ("true", "active", False), (None, "active", False), ("yes", "pending", False)], ids=repr)
async def test_load_state_registered_needs_literal_true_and_a_server_state(
        world, registered, state, expect):
    up = await load(world, with_(registered=registered, state=state, hub_url=HUB))
    assert up._registered is expect
    assert up._state == (state if expect else "new")
    if not expect:
        assert (up._code, up._name, up._note, up._hub_url) == ("", "", "", "")


@pytest.mark.parametrize("state", [["pending"], {"a": 1}, [[1]]], ids=repr)
async def test_load_state_registered_true_with_unhashable_state_never_raises(world, state):
    """PRODUCT BUG (acm_uplink.py:404): `state in _SERVER_STATES` raises TypeError for a list/dict,
    so one corrupt kv row makes start() - and EdgeAgent.start() - blow up. Must stay RED until
    the production code is fixed."""
    up = await load(world, with_(state=state))
    assert up._registered is False and up._state == "new" and up.state == "new"


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf"), -1, -1.5, True, False,
                                 "5", "nan", None, [1], {}], ids=repr)
@pytest.mark.parametrize("field", ["last_register_ts", "next_register_ts"])
async def test_load_state_bad_timestamps_become_zero(world, field, bad):
    up = await load(world, with_(**{field: bad}))
    snap = up._snapshot()
    assert snap[field] == 0.0
    assert snap["registered"] is True and snap["register_fails"] == 2   # other fields unaffected


@pytest.mark.parametrize("huge", [10 ** 400, -(10 ** 400)], ids=["plus-1e400", "minus-1e400"])
@pytest.mark.parametrize("field", ["last_register_ts", "next_register_ts"])
async def test_load_state_huge_int_timestamp_never_raises(world, field, huge):
    """PRODUCT BUG (acm_uplink.py:83): float(10**400) raises OverflowError out of start().
    Must stay RED until fixed. Any safe value in the legal range is acceptable."""
    up = await load(world, with_(**{field: huge}))
    snap = up._snapshot()
    assert 0.0 <= snap["last_register_ts"] <= T0
    assert 0.0 <= snap["next_register_ts"] <= T0 + 4320.0 + 1e-3


@pytest.mark.parametrize("raw,expect", [
    (T0 + 100, T0 + 100), (T0 + 4320, T0 + 4320), (T0 + 4321, T0 + 4320), (T0 + 1e9, T0 + 4320),
    (1e300, T0 + 4320), (0, 0.0), (5, 5.0)])
async def test_load_state_next_register_ts_is_clamped_to_now_plus_4320(world, raw, expect):
    up = await load(world, with_(next_register_ts=raw))
    assert up._snapshot()["next_register_ts"] == near(expect)


@pytest.mark.parametrize("raw,expect", [(T0 - 5, T0 - 5), (T0, T0), (T0 + 5, T0), (1e300, T0)])
async def test_load_state_last_register_ts_never_in_the_future(world, raw, expect):
    up = await load(world, with_(last_register_ts=raw))
    assert up._snapshot()["last_register_ts"] == near(expect)


async def test_far_future_next_register_does_not_lock_the_edge_out_forever(world):
    up = await load(world, with_(registered=False, state="new", next_register_ts=1e12))
    assert await up.step() == near(4320)
    world.clock.advance(4320)
    await up.step()
    assert world.hub.names() == ["register"]


@pytest.mark.parametrize("field", ["register_fails", "unknown_streak"])
@pytest.mark.parametrize("raw,expect", [
    (0, 0), (1, 1), (59, 59), (60, 60), (61, 60), (10 ** 30, 60), (-1, 0), (-10 ** 30, 0),
    (True, 0), (False, 0), (3.0, 0), (2.5, 0), ("7", 0), (None, 0), ([5], 0), (float("nan"), 0)],
    ids=repr)
async def test_load_state_counters_are_clamped_to_0_60_and_must_be_int(world, field, raw, expect):
    up = await load(world, with_(**{field: raw}))
    assert up._snapshot()[field] == expect


@pytest.mark.parametrize("code,ok", [
    ("line_01", True), ("a", True), ("a" * 64, True), ("a" * 65, False), ("Line", False),
    ("1abc", False), ("_a", False), ("a-b", False), ("a b", False), ("abc\n", False),
    ("", False), (None, False), (5, False), (["a"], False), ("lín", False), ("a\x00", False)],
    ids=repr)
async def test_load_state_code_must_match_the_code_regex(world, code, ok):
    up = await load(world, with_(code=code))
    assert up._code == (code if ok else "")


@pytest.mark.parametrize("hub,ok", [
    ("wss://hub.example.test/hub/mqtt", True), ("WSS://Hub.Example.test:443/x/", True),
    ("ws://hub.example.test/x", False), ("http://hub.example.test/x", False),
    ("https://hub.example.test/x", False), ("garbage", False), ("", False), ("wss://", False),
    ("wss://u:p@hub.example.test/x", False), ("wss://hub.example.test/x?a=1", False),
    ("wss://hub.example.test/x#f", False), (None, False), (5, False), (["wss://h/x"], False),
    ("wss://hub .test/x", False)], ids=repr)
async def test_load_state_hub_url_must_be_a_valid_wss_url(world, hub, ok):
    up = await load(world, with_(hub_url=hub))
    assert (up._hub_url != "") is ok and up.hub_url == up._hub_url
    if ok:
        assert up._hub_url.startswith("wss://")


@pytest.mark.parametrize("state", ["pending", "rejected", "revoked"])
async def test_load_state_valid_hub_url_is_dropped_unless_the_state_is_active(world, state):
    up = await load(world, with_(state=state, hub_url=HUB))
    assert up._hub_url == "" and up.hub_url == ""


@pytest.mark.parametrize("field", ["name", "note"])
@pytest.mark.parametrize("raw,expect", [
    ("Line 1", "Line 1"), ("A\x00B\x1b[31mC\n", "AB[31mC"), ("  x  ", "x"), ("​zw", "zw"),
    ("   ", ""), ("y" * 500, "y" * 200), (None, ""), (5, ""), (["a"], ""), ({"a": 1}, ""),
    ("<script>alert(1)</script>", "<script>alert(1)</script>")], ids=repr)
async def test_load_state_name_and_note_are_cleaned_and_capped(world, field, raw, expect):
    up = await load(world, with_(**{field: raw}))
    assert up._snapshot()[field] == expect
    assert all(c.isprintable() for c in up._snapshot()[field])


async def test_load_state_name_and_note_dropped_when_not_registered(world):
    up = await load(world, with_(registered=False))
    assert (up._code, up._name, up._note, up._hub_url) == ("", "", "", "")
    assert up._snapshot()["register_fails"] == 2            # counters and marks are kept


async def test_load_state_kv_get_failure_falls_back_and_never_raises(world, monkeypatch):
    real = world.store.kv_get

    def kv_get(key, default=None):
        if key == KV_STATE:
            raise sqlite3.OperationalError("locked")
        return real(key, default)

    monkeypatch.setattr(world.store, "kv_get", kv_get)
    up = await world.boot()
    assert up._snapshot() == SAFE and up.identity is not None


async def test_acm_state_never_touches_the_identity_key_in_kv(world):
    world.store.kv_set(KV_STATE, dict(GOOD, key="evil" * 16, edge_key="evil" * 16,
                                      acm_edge_key="evil" * 16))
    up = await world.boot()
    await world.ticks(up, 4)

    assert world.store.kv_get(acm_identity.KV_KEY) == KEY and up.identity.key == KEY
    stored = json.dumps(persisted(world))
    assert KEY not in stored and "evil" not in stored
    assert set(persisted(world)) == set(SAFE)


# ======================================================================
# 5. /status error paths
# ======================================================================
@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.8), ("hi", 1.2)])
async def test_poll_transient_backoff_10_to_300_and_resets_on_ok(tmp_path, mode, factor):
    w = World(tmp_path, rand=mode)
    up = await registered(w)
    w.hub.push("status", *[CONN] * 7)

    delays = await w.ticks(up, 7)

    assert delays == pytest.approx([f * factor for f in (10, 20, 40, 80, 160, 300, 300)])
    assert up.state == "pending" and w.hub.names().count("register") == 1
    assert up.view()["error"].startswith("connection")
    w.rand.calls.clear()
    w.hub.push("status", PEND, CONN)
    await w.tick(up)                                        # ok: the counter goes back to 0
    assert up.view()["error"] == ""
    assert await w.tick(up) == pytest.approx(10 * factor)
    assert set(w.rand.calls) <= {(0.9, 1.1), (0.8, 1.2)}
    await w.close()


@pytest.mark.parametrize("reply,expected", [
    (HTTP(429, {"Retry-After": "3600"}), 3600), (HTTP(429), 600), (HTTP(403), 600),
    (HTTP(503, {"Retry-After": "120"}), 120), (HTTP(503, {"Retry-After": "5"}), 10),
    (HTTP(500), 10), (HTTP(429, {"Retry-After": "99999"}), 3600), (REFUSE("busy"), 600)],
    ids=["429-3600", "429", "403", "503-120", "503-5", "500", "429-huge", "busy"])
async def test_poll_transient_honours_retry_after_and_rate_limit_floor(world, reply, expected):
    up = await registered(world)
    world.hub.push("status", reply)

    assert await world.tick(up) == pytest.approx(expected)
    assert world.hub.names().count("register") == 1


@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.8), ("hi", 1.2)])
@pytest.mark.parametrize("reply", [GARBAGE, HTTP(404), RPC_ERR, REFUSE("weird"), R(None),
                                   R({"status": "zzz"})],
                         ids=["garbage", "404", "rpc-error", "odd-error", "no-result", "bad-status"])
async def test_poll_failed_backoff_60_to_600_and_resets_on_ok(tmp_path, mode, factor, reply):
    w = World(tmp_path, rand=mode)
    up = await registered(w)
    w.hub.push("status", *[reply] * 6)

    delays = await w.ticks(up, 6)

    assert delays == pytest.approx([f * factor for f in (60, 120, 240, 480, 600, 600)])
    assert up.state == "pending" and w.hub.names().count("register") == 1
    w.hub.push("status", PEND, reply)
    await w.tick(up)
    assert await w.tick(up) == pytest.approx(60 * factor)
    await w.close()


@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.9), ("hi", 1.1)])
@pytest.mark.parametrize("error", ["invalid key", "check code does not match the key",
                                   ERR_NOT_ACTIVE, "invalid name", "invalid machine field: x",
                                   "invalid node list"])
async def test_poll_refused_waits_300s_and_never_reregisters(tmp_path, mode, factor, error):
    w = World(tmp_path, rand=mode)
    w.hub.push("register", ACT)
    up = await registered(w)
    w.hub.push("status", *[REFUSE(error)] * 8)

    delays = await w.ticks(up, 8)

    assert delays == pytest.approx([300 * factor] * 8)
    assert w.hub.names() == ["register"] + ["status"] * 8
    assert up.state == "active"                             # no automatic state change
    await w.close()


async def test_poll_hub_url_refused_clears_and_persists_hub_url_and_never_reregisters(world):
    world.hub.push("register", ACT)
    up = await registered(world)
    assert up.hub_url == HUB
    world.hub.push("status", ACT_WS, ACT_WS)

    assert await world.tick(up) == 300.0

    assert up.hub_url == "" and up.state == "active" and up.view()["error"] == ERR_HUB_URL
    assert persisted(world)["hub_url"] == "" and persisted(world)["state"] == "active"
    assert await world.tick(up) == 300.0
    await up.stop()                                         # the cleared value survives a restart
    again = await world.boot()
    assert (again.state, again.hub_url) == ("active", "")
    world.hub.push("status", ACT)                           # a good URL comes back
    await world.tick(again)
    assert again.hub_url == HUB and again.view()["error"] == ""
    assert world.hub.names().count("register") == 1


async def test_flapping_unknown_escalates_the_register_wait_from_the_second_one(world):
    up = await world.boot()
    for _ in range(5):
        delay = await world.register_when_allowed(up)       # pending -> 10 s
        world.clock.advance(delay)
        world.hub.push("status", UNK)
        assert await up.step() == 1.0 and up.state == "new"
        world.clock.advance(1.0)
    times = world.hub.times("register")

    gaps = [b - a for a, b in zip(times, times[1:])]

    # 1st unknown: floor only (360). From the 2nd on the wait is poll time (+10) + 360*2^(n-2):
    # registers at t = 0, 360, 730 (gaps 360, 370), the 3rd unknown (t=740) escalates to
    # max(1090, 740 + 720) = 1460, but the rolling-hour cap (3 marks: 0, 360, 730) holds the 4th
    # register until the first mark leaves the window: t = 3600, gap 3600 - 730 = 2870. The 4th
    # unknown (t=3610) escalates to 3610 + 1440 = 5050: the 5th register at 5050, gap 1450.
    assert gaps == [360, 10 + 360, 3600 - 730, 5050 - 3600]
    assert persisted(world)["unknown_streak"] == 5


async def test_unknown_escalation_never_moves_the_register_mark_earlier_when_the_wall_clock_steps_back(
        world):
    """The wall clock can step back (NTP, manual set). The escalated mark is max(previous mark,
    now + backoff), so a /register that was already scheduled is never pulled forward."""
    up = await world.boot()
    delay = await world.register_when_allowed(up)                       # r1 at T0
    world.clock.advance(delay)
    world.hub.push("status", UNK)
    await world.tick(up)                                                # streak 1
    await world.register_when_allowed(up)                               # r2 at T0 + 360
    mark_after_r2 = persisted(world)["next_register_ts"]
    assert mark_after_r2 == T0 + 2 * REGISTER_MIN_GAP_S
    world.clock.t = T0 - 1000                                          # the clock steps back
    world.hub.push("status", UNK)

    await up.step()                                                     # streak 2

    assert persisted(world)["next_register_ts"] >= mark_after_r2
    assert await up.step() > 1000
    assert world.hub.names().count("register") == 2


async def test_unknown_streak_resets_after_one_successful_status(world):
    up = await world.boot()
    delay = await world.register_when_allowed(up)
    world.clock.advance(delay)
    world.hub.push("status", UNK)
    await world.tick(up)                                    # unknown, streak 1
    assert persisted(world)["unknown_streak"] == 1
    delay = await world.register_when_allowed(up)
    world.clock.advance(delay)
    world.hub.push("status", PEND)
    await world.tick(up)                                    # an ok /status -> streak 0
    assert persisted(world)["unknown_streak"] == 0
    world.hub.push("status", UNK)
    await world.tick(up)                                    # streak 1 again: no escalation

    saved = persisted(world)
    assert saved["unknown_streak"] == 1
    assert saved["next_register_ts"] == saved["last_register_ts"] + REGISTER_MIN_GAP_S


async def test_unknown_streak_survives_a_restart(world):
    up = await world.boot()
    await world.tick(up)
    world.hub.push("status", UNK)
    await world.tick(up)
    await up.stop()

    again = await world.boot()

    assert again._snapshot()["unknown_streak"] == 1


# ======================================================================
# 6. the loop (_enrol_loop + _wait)
# ======================================================================
def scripted_step(items):
    it = iter(items)

    async def step(self):
        item = next(it)
        if isinstance(item, BaseException):
            raise item
        return item
    return step


@pytest.mark.parametrize("exc", [
    RuntimeError("SECRET /etc/odoo.conf https://user:pw@proxy"), KeyError("SECRET"),
    RecursionError("SECRET"), AssertionError("SECRET"), ValueError("SECRET"),
    OSError("SECRET"), ZeroDivisionError("SECRET")], ids=lambda e: type(e).__name__)
async def test_loop_survives_a_step_exception_sleeps_60s_and_logs_only_the_class_name(
        world, monkeypatch, acm_logs, exc):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    waits, errors = [], []
    monkeypatch.setattr(AcmUplink, "step", scripted_step([exc, 5.0, exc, 7.0]))

    async def fake_wait(self, delay):
        waits.append(delay)
        errors.append(self._error)
        if len(waits) == 4:
            self._stopping.set()
        await asyncio.sleep(0)                      # yield: a runaway loop must not starve wait_for

    monkeypatch.setattr(AcmUplink, "_wait", fake_wait)
    up = await world.boot()

    await asyncio.wait_for(up._task, 2)

    name = type(exc).__name__
    assert waits == [LOOP_ERROR_SLEEP_S, 5.0, LOOP_ERROR_SLEEP_S, 7.0]
    assert errors[0] == errors[2] == "internal: %s" % name
    assert up.view()["error"] == "internal: %s" % name
    blob = log_blob(acm_logs)
    assert name in blob and "SECRET" not in blob and "proxy" not in blob and "/etc" not in blob
    assert not [r for r in acm_records(acm_logs) if r.exc_info]          # no traceback


async def test_loop_cancelled_error_propagates_and_is_not_swallowed(world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    monkeypatch.setattr(AcmUplink, "step", scripted_step([asyncio.CancelledError()]))
    up = world.make()

    task = asyncio.create_task(up._enrol_loop())
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert task.cancelled()


async def test_loop_end_to_end_registers_polls_and_stop_is_prompt(world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    monkeypatch.setattr(acm_uplink_module, "LOOP_MIN_SLEEP_S", 0.001)   # the 1 s floor is tested below
    world.hub.default["status"] = ACT
    up = world.make(clock=time.time, rand=lambda a, b: 0.0005)          # tiny real delays
    await up.start()
    for _ in range(100):
        if len(world.hub.calls) >= 3:
            break
        await asyncio.sleep(0.01)
    started = time.monotonic()

    await up.stop()

    assert time.monotonic() - started < 0.5
    names = world.hub.names()
    assert len(names) >= 3 and names[0] == "register" and names.count("register") == 1
    assert up._task is None and up.client is None
    assert up.status() == {"state": "configured"}


async def test_start_after_stop_on_the_same_instance_runs_the_loop_again(world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    monkeypatch.setattr(acm_uplink_module, "LOOP_MIN_SLEEP_S", 0.001)
    world.hub.default["status"] = ACT
    up = world.make(clock=time.time, rand=lambda a, b: 0.0005)

    async def until(count):
        for _ in range(200):
            if len(world.hub.calls) >= count:
                return
            await asyncio.sleep(0.01)
        raise AssertionError("loop did not make %d requests: %s" % (count, world.hub.names()))

    await up.start()
    await until(2)
    await up.stop()
    seen = len(world.hub.calls)

    await up.start()                                    # the stop flag must be cleared again

    await until(seen + 2)
    assert world.hub.names()[seen] == "status" and world.hub.names().count("register") == 1


async def test_steady_state_polling_does_not_rewrite_the_kv_record(world):
    world.hub.push("register", ACT)
    world.hub.default["status"] = ACT
    up = await world.boot()
    await world.tick(up)
    await up.stop()
    up = await world.boot()                             # restart into the same state
    writes = []
    real = world.store.kv_set

    def kv_set(key, value):
        writes.append(key)
        return real(key, value)

    world.store.kv_set = kv_set

    await world.ticks(up, 5)

    assert writes == [] and up.state == "active"        # unchanged state is not rewritten (SD wear)
    world.hub.push("status", REV)
    await world.tick(up)
    assert writes == [KV_STATE]                         # a real change is


async def test_stop_cancels_a_loop_blocked_in_wait_promptly(world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    monkeypatch.setattr(AcmUplink, "step", scripted_step([3600.0]))
    up = await world.boot()
    task = up._task
    await asyncio.sleep(0.02)                                           # now asleep in _wait(3600)

    started = time.monotonic()
    await asyncio.wait_for(up.stop(), 1)

    assert time.monotonic() - started < 0.5 and task.done() and up._task is None


async def test_stop_cancels_a_register_in_flight_and_leaves_no_registering_phase(
        world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    gate, entered = asyncio.Event(), asyncio.Event()

    async def hang(identity):
        entered.set()
        await gate.wait()

    up = world.make()
    await up.start()
    monkeypatch.setattr(up.client, "register", hang)
    await asyncio.wait_for(entered.wait(), 1)
    assert up.state == "registering"

    started = time.monotonic()
    await asyncio.wait_for(up.stop(), 1)

    assert time.monotonic() - started < 0.5 and up._phase == ""
    monkeypatch.setattr(AcmUplink, "_enrol_loop", lambda self: asyncio.sleep(0))
    again = await world.boot()                      # the 360 s mark was written BEFORE the send
    assert await again.step() == near(REGISTER_MIN_GAP_S)
    assert world.hub.calls == []


async def test_unexpected_register_exception_cannot_hot_loop_the_register_endpoint(
        world, monkeypatch):
    """client.register raises something _call does not catch. The loop sleeps 60 s, but the 360 s
    floor was written before the send, so one simulated hour makes at most 10 attempts."""
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    calls = []

    async def boom(identity):
        calls.append(world.clock())
        raise RuntimeError("SECRET")

    async def fake_wait(self, delay):
        world.clock.advance(delay)
        if world.clock() >= T0 + 3600:
            self._stopping.set()
        await asyncio.sleep(0)

    monkeypatch.setattr(AcmUplink, "_wait", fake_wait)
    up = world.make()
    await up.start()
    monkeypatch.setattr(up.client, "register", boom)

    await asyncio.wait_for(up._task, 2)

    assert 2 <= len(calls) <= 10
    assert all(b - a >= REGISTER_MIN_GAP_S for a, b in zip(calls, calls[1:]))
    assert up._phase == "" and up.view()["error"] == "internal: RuntimeError"


async def test_start_twice_and_stop_before_start_do_not_raise(world):
    fresh = world.make()
    await fresh.stop()                                                  # stop before start
    await fresh.stop()
    assert fresh.status() == {"state": "configured"}

    up = await world.boot()
    first = up._task
    client = up.client
    await up.start()                                                    # start twice: no-op
    assert up._task is first and up.client is client                    # no orphan second loop
    await up.stop()
    await asyncio.sleep(0.05)
    assert first.done() and up._task is None                            # no leaked task
    await up.stop()


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf"), None, "5", [1], {}, b"1"],
                         ids=repr)
async def test_wait_falls_back_to_60s_for_non_finite_or_non_numeric(world, bad):
    up = world.make()
    up._stopping.set()                                                  # so it does not really sleep

    await asyncio.wait_for(up._wait(bad), 1)

    assert up._next_attempt_ts == T0 + LOOP_ERROR_SLEEP_S


@pytest.mark.parametrize("neg", [-1, -0.5, -1e9, -0.0])
async def test_wait_never_sleeps_less_than_the_loop_floor(world, neg):
    """Review 7b: một step() trả <= 0 không được làm vòng quay vòng - sàn LOOP_MIN_SLEEP_S."""
    up = world.make()
    up._stopping.set()                                                  # so it does not really sleep

    await asyncio.wait_for(up._wait(neg), 1)

    assert up._next_attempt_ts == T0 + LOOP_MIN_SLEEP_S


async def test_wait_floors_small_delays_sleeps_the_delay_and_wakes_on_stop(world, monkeypatch):
    up = world.make()
    up._stopping.set()
    await up._wait(0.05)
    assert up._next_attempt_ts == T0 + LOOP_MIN_SLEEP_S                 # 0.05 -> floor
    up._stopping.clear()
    monkeypatch.setattr(acm_uplink_module, "LOOP_MIN_SLEEP_S", 0.001)
    started = time.monotonic()
    await up._wait(0.05)
    assert 0.04 <= time.monotonic() - started < 0.5
    assert up._next_attempt_ts == T0 + 0.05

    task = asyncio.create_task(up._wait(3600))
    await asyncio.sleep(0.02)
    up._stopping.set()
    await asyncio.wait_for(task, 0.5)


async def test_view_next_attempt_s_counts_down_and_is_never_negative(world):
    up = await world.boot()
    up._stopping.set()
    await up._wait(100)

    assert up.view()["next_attempt_s"] == 100
    world.clock.advance(30)
    assert up.view()["next_attempt_s"] == 70
    world.clock.advance(1000)
    assert up.view()["next_attempt_s"] == 0
    assert world.make().view()["next_attempt_s"] == 0                   # not started


# ======================================================================
# 7. secrets in logs / view / kv
# ======================================================================
async def test_nothing_secret_in_logs_view_status_or_kv_through_every_path(world, acm_logs):
    up = await world.boot()
    world.hub.push("register", CONN, HTTP(429, {"Retry-After": "5"}), HTTP(403), HTTP(500),
                   GARBAGE, REFUSE("invalid name"), RPC_ERR, REFUSE("busy"), ACT)
    world.hub.push("status", CONN, GARBAGE, REFUSE("invalid key"), ACT_WS, ACT, UNK, UNK, PEND,
                   REV, REJ, HTTP(500), RPC_ERR, UNK)
    await world.ticks(up, 60)
    settings.acm_url = ""
    await world.tick(up)
    settings.acm_url = BASE
    up.store.kv_set(KV_STATE, "garbage")
    again = await world.boot()
    await up.stop()
    await again.stop()

    blob = log_blob(acm_logs)
    assert blob and no_secret(blob) and up.identity.check_code in blob   # the check code MAY be logged
    for obj in (up.view(), up.status(), again.view(), persisted(world)):
        assert no_secret(json.dumps(obj))
    assert no_secret(repr(up.identity)) and no_secret(repr(up.view()))
    assert [r for r in acm_records(acm_logs) if r.levelno >= logging.WARNING]


# ======================================================================
# 8. regression tests for the python-reviewer r1 fixes (round 2)
# ======================================================================
def error_records(caplog, name="edge.acm_uplink"):
    return [r for r in caplog.records if r.name == name and r.levelno >= logging.ERROR]


async def test_pending_polls_counter_is_capped_so_a_long_wait_never_overflows_the_ladder(
        tmp_path, acm_logs):
    """Review r1 finding (orange): `2.0 ** n` raises OverflowError at n = 1024, i.e. after ~17 h of
    overnight `pending`. 1100 consecutive pending polls must keep ticking at 60 s +-10 %."""
    w = World(tmp_path, rand=random.Random(7).uniform)
    up = await w.boot()
    first = await w.tick(up)                                  # /register -> pending
    assert 9.0 <= first <= 11.0

    delays = [await w.tick(up) for _ in range(1100)]          # OverflowError without the cap

    assert w.hub.names() == ["register"] + ["status"] * 1100
    assert 18.0 <= delays[0] <= 22.0 and 36.0 <= delays[1] <= 44.0     # 10 -> 20 -> 40 -> 60
    assert all(54.0 <= d <= 66.0 for d in delays[2:]), (min(delays[2:]), max(delays[2:]))
    assert up.view()["error"] == "" and up.state == "pending"
    assert up._pending_polls == acm_uplink_module._COUNTER_MAX
    assert not [r for r in acm_records(acm_logs) if r.levelno >= logging.WARNING]
    assert persisted(w)["state"] == "pending"
    await w.close()


@pytest.mark.parametrize("exc", [
    RuntimeError("SECRET /etc/odoo.conf https://u:pw@proxy"), KeyError("SECRET"),
    OverflowError("SECRET"), TypeError("SECRET"), ValueError("SECRET"), RecursionError("SECRET")],
    ids=lambda e: type(e).__name__)
async def test_apply_loaded_failing_midway_leaves_every_field_at_its_default_and_start_survives(
        world, monkeypatch, acm_logs, exc):
    """Review r1: `_load_state` = read + `_apply_loaded` under a catch-all. Whatever the second one
    raises after PARTIAL assignment, no partial state survives, only the class name is logged and
    start() does not raise (EdgeAgent.start() must not die on one corrupt kv row)."""
    world.store.kv_set(KV_STATE, GOOD)

    def half_way(self, raw):
        self._registered = True
        self._state = "active"
        self._code, self._name, self._note, self._hub_url = "line_01", "n", "x", HUB
        self._last_register_ts, self._next_register_ts = T0 - 1, T0 + 99
        self._register_times = [T0 - 30, T0 - 20, T0 - 10]               # round 3: the cap marks too
        self._register_fails, self._unknown_streak = 7, 5
        self._persisted = {"registered": True}
        raise exc

    monkeypatch.setattr(AcmUplink, "_apply_loaded", half_way)

    up = await world.boot()                                              # must not raise

    assert up._task is not None and not up._task.done()
    assert up._snapshot() == SAFE and up._persisted is None
    assert (up.state, up.hub_url) == ("new", "")
    warnings = [r for r in acm_records(acm_logs) if r.levelno == logging.WARNING]
    assert any(type(exc).__name__ in r.getMessage() for r in warnings)
    blob = log_blob(acm_logs)
    assert "SECRET" not in blob and "proxy" not in blob and "/etc" not in blob
    assert not [r for r in acm_records(acm_logs) if r.exc_info]
    assert await up.step() == 10.0 and world.hub.names() == ["register"]  # a fresh edge registers once
    assert persisted(world)["registered"] is True


async def test_apply_loaded_real_failure_after_partial_assignment_falls_back_to_the_defaults(
        world, monkeypatch, acm_logs):
    """The REAL `_apply_loaded` assigns registered/state/code before it reaches `_clean`."""
    world.store.kv_set(KV_STATE, GOOD)

    def boom(value):
        raise ValueError("SECRET")

    monkeypatch.setattr(acm_uplink_module, "_clean", boom)

    up = await world.boot()

    assert up._snapshot() == SAFE and up._persisted is None
    assert (up.state, up.hub_url, up._registered) == ("new", "", False)
    assert "ValueError" in log_blob(acm_logs) and "SECRET" not in log_blob(acm_logs)


@pytest.mark.parametrize("huge", [10 ** 400, -(10 ** 400), 10 ** 309, -(10 ** 309)],
                         ids=["plus-1e400", "minus-1e400", "plus-1e309", "minus-1e309"])
async def test_timestamp_helper_turns_an_int_too_big_for_a_float_into_zero(huge):
    """Review r1: float(10**400) raises OverflowError; `_timestamp` must absorb it."""
    assert acm_uplink_module._timestamp(huge) == 0.0
    assert acm_uplink_module._timestamp(10 ** 308) == float(10 ** 308)       # still-finite ints pass


@pytest.mark.parametrize("back", [365 * 86400.0, 4000.0], ids=["one-year", "4000s"])
async def test_backwards_wall_clock_step_does_not_park_register_for_a_year(world, back):
    """Review r1: after a 429 (mark = now + 600) the wall clock is set back (by a year, or just far
    enough that the mark is > 4320 s ahead). `_register` clamps the in-memory mark to now + 4320
    instead of sleeping; the 360 s floor stays."""
    world.hub.push("register", HTTP(429), HTTP(500))
    up = await world.boot()
    assert await up.step() == near(600) and up._next_register_ts == near(T0 + 600)
    year = back
    world.clock.t = T0 - year                                            # NTP / manual set, backwards

    wait = await up.step()

    assert REGISTER_MIN_GAP_S <= wait <= 4320 + 1e-3
    assert wait == near(4320)
    assert up._next_register_ts == near(T0 - year + 4320)                # the stored mark is clamped
    assert world.hub.names() == ["register"]                             # nothing was sent early
    world.clock.advance(4320 - 1)
    assert await up.step() == near(1) and world.hub.names() == ["register"]
    world.clock.advance(1)
    delay = await up.step()                                              # allowed again: register #2 (500)
    assert world.hub.names() == ["register", "register"]
    assert delay == near(720) and delay >= REGISTER_MIN_GAP_S           # 2nd failure: 360 * 2
    sent_at = world.clock()
    world.clock.advance(delay - 1)
    await up.step()
    assert world.hub.names() == ["register", "register"]                 # floor from the LAST send holds
    world.clock.advance(1)
    await up.step()
    times = world.hub.times("register")
    assert len(times) == 3 and times[2] - sent_at >= REGISTER_MIN_GAP_S


async def test_register_mark_within_the_legal_window_is_not_clamped(world):
    """A mark only slightly in the future (a normal 429 wait) must be returned as is."""
    world.hub.push("register", HTTP(429))
    up = await world.boot()
    await up.step()
    world.clock.advance(100)

    assert await up.step() == near(500) and up._next_register_ts == near(T0 + 600)


@pytest.mark.parametrize("delay", [0, 0.0, -0.0, -1, -1e9, 1e-9, 0.001, 0.5, 0.999999],
                         ids=repr)
async def test_wait_floor_is_one_second_for_zero_negative_and_tiny_delays(world, delay):
    assert acm_uplink_module.LOOP_MIN_SLEEP_S == 1.0
    up = world.make()
    up._stopping.set()                                                  # so it does not really sleep

    await asyncio.wait_for(up._wait(delay), 1)

    assert up._next_attempt_ts == T0 + 1.0


@pytest.mark.parametrize("delay", [1.0, 1.5, 60, 3600.0], ids=repr)
async def test_wait_keeps_delays_at_or_above_the_floor_untouched(world, delay):
    up = world.make()
    up._stopping.set()

    await asyncio.wait_for(up._wait(delay), 1)

    assert up._next_attempt_ts == T0 + delay


async def test_a_step_returning_zero_cannot_spin_the_real_loop(world, monkeypatch):
    """Floor probe with the module constant left at 1.0: in ~0.3 s a stubbed step() that always
    answers 0.0 may run at most once (the first call), never as a busy loop."""
    assert acm_uplink_module.LOOP_MIN_SLEEP_S == 1.0
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    calls = []

    async def zero_step(self):
        calls.append(1)
        return 0.0

    monkeypatch.setattr(AcmUplink, "step", zero_step)
    up = await world.boot()

    await asyncio.sleep(0.3)
    await up.stop()

    assert len(calls) == 1, "step() ran %d times in 0.3 s: the loop spins" % len(calls)


async def test_start_twice_while_the_loop_is_alive_is_a_noop_one_loop_one_client(world, monkeypatch):
    loops, built = [], []

    async def counting_loop(self):
        loops.append(1)
        await self._stopping.wait()

    monkeypatch.setattr(AcmUplink, "_enrol_loop", counting_loop)

    def factory():
        built.append(1)
        return AcmClient(transport=httpx.MockTransport(world.hub))

    up = AcmUplink(world.store, client_factory=factory, clock=world.clock, rand=world.rand)
    world.ups.append(up)
    await up.start()
    task, client, identity = up._task, up.client, up.identity

    await up.start()
    await up.start()
    await asyncio.sleep(0)

    assert up._task is task and up.client is client and up.identity is identity
    assert loops == [1] and built == [1]
    assert not task.done() and up.state == "new"
    await up.stop()
    assert task.done() and up._task is None


async def test_stop_ends_a_loop_that_swallowed_the_cancellation_through_the_stop_flag(
        world, monkeypatch):
    """Since start() twice is a no-op, only this shape still proves stop() sets the flag: a step()
    that eats the CancelledError must not leave a loop sleeping in `_wait` for 3600 s."""
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    entered = asyncio.Event()

    async def stubborn_step(self):
        entered.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            return 3600.0                                               # swallows the cancel

    monkeypatch.setattr(AcmUplink, "step", stubborn_step)
    up = await world.boot()
    task = up._task
    await asyncio.wait_for(entered.wait(), 1)

    started = time.monotonic()
    await asyncio.wait_for(up.stop(), 1)

    assert task.done() and time.monotonic() - started < 0.5 and up._task is None


async def test_start_after_the_loop_task_died_starts_a_new_loop(world):
    up = await world.boot()
    dead = up._task
    dead.cancel()
    await asyncio.gather(dead, return_exceptions=True)
    assert dead.done() and up.state == "stopped"

    await up.start()                                                    # NOT a no-op any more

    assert up._task is not dead and not up._task.done()
    assert up.state == "new" and enrol_status(up) == {"state": "configured", "enrol": "new"}
    await up.stop()


async def test_loop_ending_by_itself_with_an_exception_logs_the_class_only_and_reports_stopped(
        world, monkeypatch, acm_logs):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    monkeypatch.setattr(AcmUplink, "step", scripted_step([5.0]))

    async def dying_wait(self, delay):
        raise RuntimeError("SECRET /etc/odoo.conf https://u:pw@proxy")

    monkeypatch.setattr(AcmUplink, "_wait", dying_wait)
    up = await world.boot()

    await asyncio.wait({up._task}, timeout=2)
    await asyncio.sleep(0)

    errors = error_records(acm_logs)
    assert [r.getMessage() for r in errors] == [
        "profile acm: vòng đăng ký đã dừng bất thường: RuntimeError"]
    assert not errors[0].exc_info
    blob = log_blob(acm_logs)
    assert "SECRET" not in blob and "proxy" not in blob and "/etc" not in blob
    assert enrol_status(up) == {"state": "configured", "enrol": "stopped"}
    assert up.view()["state"] == "stopped" and up.state == "stopped"
    assert no_secret(json.dumps(up.status())) and no_secret(json.dumps(up.view()))
    await up.stop()
    assert up._task is None and up.status() == {"state": "configured"}


async def test_loop_ending_by_itself_without_an_exception_logs_no_class_suffix(world, acm_logs):
    up = await world.boot()
    up._stopping.set()                                                  # the idle loop just returns

    await asyncio.wait({up._task, up._nodes_task, up._hub_task, up._drain_task}, timeout=2)
    await asyncio.sleep(0)

    # Cả vòng announce node (bước 10), vòng kết nối hub (bước 12a) và vòng xả outbox (bước 12b)
    # cũng thoát khi _stopping bật: cùng quy ước "tự kết thúc = lỗi".
    assert sorted(r.getMessage() for r in error_records(acm_logs)) == [
        "profile acm: vòng announce node đã dừng bất thường",
        "profile acm: vòng kết nối hub đã dừng bất thường",
        "profile acm: vòng xả outbox đã dừng bất thường",
        "profile acm: vòng đăng ký đã dừng bất thường"]
    assert up.state == "stopped"


async def test_a_cancelled_loop_task_logs_nothing_and_stop_leaves_no_task(world, acm_logs):
    up = await world.boot()
    task = up._task

    await up.stop()
    await asyncio.sleep(0)

    assert task.cancelled() and up._task is None
    assert not [r for r in acm_logs.records if r.levelno >= logging.ERROR]   # incl. asyncio's own

    again = await world.boot()                                          # cancelled behind stop()'s back
    again._task.cancel()
    await asyncio.gather(again._task, return_exceptions=True)
    await asyncio.sleep(0)

    assert again.state == "stopped"
    assert not [r for r in acm_logs.records if r.levelno >= logging.ERROR]


@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.9), ("hi", 1.1)])
async def test_register_refused_for_hub_url_marks_registered_active_and_never_registers_again(
        tmp_path, acm_logs, mode, factor):
    """Odoo approved this edge but sent a non-wss hub URL: registering again is pointless and burns
    the 10/h/IP bucket. The machine becomes `registered` + active with no hub URL, then POLLS."""
    w = World(tmp_path, rand=mode)
    w.hub.push("register", HTTP(500), ACT_WS)
    up = await w.boot()
    await w.register_when_allowed(up)                                   # attempt 1 fails
    assert persisted(w)["register_fails"] == 1
    w.rand.calls.clear()
    delay = await w.register_when_allowed(up)                           # attempt 2: ws:// URL

    assert delay == pytest.approx(300 * factor)
    assert w.rand.calls == [(0.9, 1.1)]                                 # the poll jitter, not the register one
    assert (up._registered, up.state, up.hub_url, up._hub_url) == (True, "active", "", "")
    assert up.view()["error"] == ERR_HUB_URL == "hub url not wss"
    assert up._register_fails == 0
    saved = persisted(w)
    assert (saved["registered"], saved["state"], saved["hub_url"], saved["register_fails"]) == (
        True, "active", "", 0)
    assert w.hub.names() == ["register", "register"]

    # never a third /register, however long the polling runs; the polls are /status
    w.hub.push("status", ACT_WS, ACT_WS, ACT, PEND)
    delays = []
    for _ in range(4):
        w.clock.advance(delay)
        delay = await up.step()
        delays.append(delay)
    assert w.hub.names() == ["register", "register"] + ["status"] * 4
    assert delays[:2] == pytest.approx([300 * factor] * 2) and up.hub_url == ""
    w.clock.advance(86400)
    for _ in range(3):
        await w.tick(up)
    assert w.hub.names().count("register") == 2


async def test_register_refused_for_hub_url_survives_a_restart_and_resumes_polling(tmp_path):
    w = World(tmp_path)
    w.hub.push("register", ACT_WS)
    up = await w.boot()
    await w.tick(up)                                                    # register: ws:// URL
    await up.stop()

    again = await w.boot()                                              # persisted state resumes
    w.clock.advance(10 ** 6)                                            # even long after the floor
    w.hub.push("status", ACT)
    delay = await again.step()

    assert (again._registered, again.state) == (True, "active")
    assert w.hub.names() == ["register", "status"]
    assert again.hub_url == HUB and again.view()["error"] == "" and delay == near(60)
    await w.close()


# ======================================================================
# 9. rolling-hour register cap (round 3): at most REGISTER_MAX_PER_HOUR = 3 /register per 3600 s
# ======================================================================
CAP_ERROR = "register cap reached"


def worst_window(times, width=3600.0):
    """Largest number of marks inside any half-open window (t - width, t] ending at a mark."""
    return max((sum(1 for u in times if t - width < u <= t) for t in times), default=0)


async def send_three_failing_registers(world):
    """500 replies: registers at T0, T0+360, T0+1080 (backoff 360, 720, 1440). Clock at T0+1080."""
    world.hub.default["register"] = HTTP(500)
    up = await world.boot()
    for _ in range(3):
        await world.register_when_allowed(up)
    assert world.hub.times("register") == [T0, T0 + 360, T0 + 1080]
    return up


async def boot_with_marks(world, marks, **over):
    return await load(world, dict(SAFE, register_times=marks, **over))


async def test_cap_exactly_three_registers_per_hour_the_fourth_is_held_until_the_oldest_leaves(
        world):
    up = await send_three_failing_registers(world)
    world.clock.t = T0 + 2520                              # the 4th is due by the floor/backoff...

    wait = await up.step()

    assert wait == near(3600 - 2520)                       # ...but the cap says oldest(T0) + 3600 - now
    assert world.hub.names() == ["register"] * 3           # NOTHING was sent
    assert up.view()["error"] == "http 500"                # an older real error is NOT overwritten
    assert persisted(world)["register_times"] == [T0, T0 + 360, T0 + 1080]
    world.clock.t = T0 + 3599                              # 1 s before the oldest leaves the window
    assert await up.step() == 1.0 and len(world.hub.calls) == 3
    world.clock.t = T0 + 3600                              # the oldest mark is exactly 3600 s old: out
    await up.step()
    assert len(world.hub.times("register")) == 4 and world.hub.times("register")[3] == T0 + 3600
    assert persisted(world)["register_times"] == [T0 + 360, T0 + 1080, T0 + 3600]
    assert worst_window(world.hub.times("register")) == 3


@pytest.mark.parametrize("marks,wait", [
    ([T0 - 30, T0 - 20, T0 - 10], 3570),
    ([T0 - 3000, T0 - 2000, T0 - 1000, T0 - 100], 1600),   # 4 marks: waits for recent[-3], not [0]
    ([T0 - 30, T0 - 20, T0], 3570),                        # a mark AT now still counts (<= now)
    ([T0 - 3599, T0 - 100, T0 - 50], 1.0),                 # the true remainder is 1 s
    ([T0 - 3599.5, T0 - 100, T0 - 50], 1.0),               # 0.5 s left: floored at LOOP_MIN_SLEEP_S
], ids=["three", "four", "mark-at-now", "edge-1s", "edge-half-s"])
async def test_cap_hold_returns_oldest_plus_hour_minus_now_floored_and_sends_nothing(
        world, marks, wait):
    up = await boot_with_marks(world, marks)
    assert up._register_times == sorted(marks)

    assert await up.step() == near(wait)

    assert world.hub.calls == [] and up.view()["error"] == CAP_ERROR
    assert up._register_times == sorted(marks)             # a hold does not touch the marks


async def test_cap_hold_trims_marks_that_aged_out_since_the_load(world):
    up = await boot_with_marks(world, [T0 - 3500, T0 - 3000, T0 - 100, T0 - 50])
    assert len(up._register_times) == 4
    world.clock.advance(200)                               # T0 - 3500 is now 3700 s old

    assert await up.step() == near(3600 - 3200)            # oldest still-fresh mark: T0 - 3000

    assert up._register_times == [T0 - 3000, T0 - 100, T0 - 50] and world.hub.calls == []


async def test_cap_mark_exactly_one_hour_old_is_outside_the_window(world):
    up = await boot_with_marks(world, [T0 - 3600, T0 - 100, T0 - 50])
    assert up._register_times == [T0 - 100, T0 - 50]       # strict lower bound on load too

    await up.step()

    assert world.hub.names() == ["register"]
    assert persisted(world)["register_times"] == [T0 - 100, T0 - 50, T0]


@pytest.mark.parametrize("pattern", ["unknown-only", "ok-then-unknown"])
@pytest.mark.parametrize("restart", [False, True], ids=["same-process", "restart-each-cycle"])
async def test_flapping_register_never_exceeds_3_in_any_rolling_hour_over_6_hours(
        tmp_path, pattern, restart):
    """register ok -> /status unknown -> register ... forever. `ok-then-unknown` lets one ok /status
    reset the unknown streak, so only the floor (360 s) and the cap limit it."""
    w = World(tmp_path)
    up = await w.boot()
    end = T0 + 6 * 3600
    steps = []
    while w.clock() < end:
        delay = await w.register_when_allowed(up)
        w.clock.advance(delay)
        if pattern == "ok-then-unknown":
            w.hub.push("status", PEND)
            w.clock.advance(await up.step())
        w.hub.push("status", UNK)
        steps.append(await up.step())
        w.clock.advance(1.0)
        assert len(persisted(w)["register_times"]) <= 3
        if restart:
            await up.stop()
            up = await w.boot()

    times = w.hub.times("register")
    assert set(steps) == {1.0}
    assert worst_window(times) <= 3, times
    assert all(b - a >= REGISTER_MIN_GAP_S for a, b in zip(times, times[1:]))
    # not over-strict: unknown-only escalates (marks at 0, 360, 730, 3600, 5050, 7940...) = 10 in
    # 6 h; ok-then-unknown is limited by the cap alone = about 3 per hour (at least 15 in 6 h).
    assert len(times) >= (10 if pattern == "unknown-only" else 15)
    await w.close()


async def test_cap_marks_survive_a_restart_and_a_restart_does_not_reset_the_cap(world):
    up = await send_three_failing_registers(world)
    await up.stop()
    world.clock.t = T0 + 2520

    again = await world.boot()                             # a new AcmUplink on the same store

    assert again._register_times == [T0, T0 + 360, T0 + 1080]
    assert await again.step() == near(1080)                # held by the cap, not sent
    assert len(world.hub.calls) == 3
    await again.stop()
    third = await world.boot()                             # and again
    assert await third.step() == near(1080) and len(world.hub.calls) == 3
    world.clock.t = T0 + 3600
    await third.step()
    assert len(world.hub.calls) == 4


async def test_cap_mark_is_persisted_before_the_request_goes_out(world):
    seen = []

    def probe(request):
        seen.append(list(persisted(world)["register_times"]))
        return HTTP(500)(request)

    world.hub.default["register"] = probe
    up = await world.boot()

    await up.step()

    assert seen == [[T0]]                                  # the mark was in kv while the request flew


async def test_cap_mark_survives_cancelling_a_register_in_flight(world, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    entered = asyncio.Event()

    async def hang(identity):
        entered.set()
        await asyncio.sleep(3600)

    up = world.make()
    await up.start()
    monkeypatch.setattr(up.client, "register", hang)
    await asyncio.wait_for(entered.wait(), 1)

    await asyncio.wait_for(up.stop(), 1)

    assert persisted(world)["register_times"] == [T0]       # a crash mid-send still counts the attempt


@pytest.mark.parametrize("reply", [PEND, ACT, ACT_WS, REJ, REV, HTTP(500), CONN, GARBAGE, UNK,
                                   HTTP(429), REFUSE("invalid name")],
                         ids=["pending", "active", "hub-url", "rejected", "revoked", "500", "conn",
                              "garbage", "unknown", "429", "refused"])
async def test_cap_every_register_outcome_that_sent_a_request_keeps_its_mark(world, reply):
    world.hub.push("register", reply)
    up = await world.boot()

    await up.step()

    assert len(world.hub.calls) == 1
    assert up._register_times == [T0] and persisted(world)["register_times"] == [T0]


@pytest.mark.parametrize("raw", ["x", "", 5, 1.5, True, False, None, {"a": 1}, {}, "[1]"],
                         ids=repr)
async def test_load_register_times_must_be_a_list(world, raw):
    up = await load(world, with_(register_times=raw))      # does not raise

    # only the marks are dropped: a corrupt list must not wipe the rest of a good registered state
    assert up._snapshot() == with_(register_times=[])
    assert up._task is not None and not up._task.done() and up.state == "active"


@pytest.mark.parametrize("raw", [
    ["a"], ["1800000000"], [True, False], [-5, -1.5], [10 ** 400, -(10 ** 400)],
    [float("nan")], [float("inf"), float("-inf")], [None, [1], {}], [0, 0.0],
    [T0 + 1, T0 + 500, T0 + 86400, 1e300],                 # future marks (the clock was set back)
    [T0 - 3600, T0 - 3601, T0 - 86400, 1.0],               # stale marks
], ids=repr)
async def test_load_register_times_with_hostile_or_unusable_entries_gives_an_empty_list(world, raw):
    up = await load(world, with_(register_times=raw))      # does not raise

    assert up._snapshot() == with_(register_times=[])      # the rest of the state is untouched
    assert up.state == "active"


@pytest.mark.parametrize("raw", [["a", True, None, 10 ** 400], [T0 + 1, T0 + 500, 1e300],
                                 [T0 - 3600, T0 - 4000, 1.0]], ids=["junk", "future", "stale"])
async def test_load_unusable_register_times_do_not_lock_a_fresh_edge_out(world, raw):
    up = await boot_with_marks(world, raw)

    assert await up.step() == 10.0 and world.hub.names() == ["register"]
    assert persisted(world)["register_times"] == [T0]


async def test_load_register_times_keeps_the_good_entries_sorted_and_floats(world):
    raw = ["a", T0 - 100, True, T0 - 3000, 10 ** 400, T0 - 50, int(T0) - 1500, T0 + 5, T0 - 4000]

    up = await boot_with_marks(world, raw)

    assert up._register_times == [T0 - 3000, int(T0) - 1500, T0 - 100, T0 - 50]
    assert all(type(t) is float for t in up._register_times)         # ints become floats
    assert world.store.kv_get(KV_STATE) == dict(SAFE, register_times=raw)      # not rewritten on load


async def test_load_register_times_unsorted_input_is_sorted(world):
    up = await boot_with_marks(world, [T0 - 10, T0 - 3000, T0 - 500])

    assert up._register_times == [T0 - 3000, T0 - 500, T0 - 10]
    assert await up.step() == near(600)                     # oldest (T0-3000) + 3600 - now


async def test_load_register_times_keeps_at_most_the_last_10_entries(world):
    marks = [T0 - 3000 + 10 * i for i in range(14)]

    up = await boot_with_marks(world, marks)

    assert up._register_times == marks[-10:]
    assert len(up._snapshot()["register_times"]) == 10


async def test_register_times_in_the_future_are_dropped_after_a_backwards_clock_step(world):
    up = await send_three_failing_registers(world)
    year = 365 * 86400.0
    world.clock.t = T0 - year                              # the wall clock goes back a year

    wait = await up.step()                                 # next_register_ts is clamped to +4320
    assert wait == near(4320) and len(world.hub.calls) == 3
    world.clock.advance(4320)
    await up.step()

    assert len(world.hub.calls) == 4                       # NOT locked for a year by 3 future marks
    assert up._register_times == [T0 - year + 4320]        # the future marks are gone
    assert persisted(world)["register_times"] == [T0 - year + 4320]


async def test_cap_persist_failure_sends_nothing_and_counts_nothing(world, acm_logs):
    up = await world.boot()
    failing = [True]
    real = world.store.kv_set

    def kv_set(key, value):
        if failing[0]:
            raise OSError("disk full SECRET")
        return real(key, value)

    world.store.kv_set = kv_set
    for _ in range(6):                                     # many failed attempts, one per floor
        assert await up.step() == REGISTER_MIN_GAP_S
        assert up._register_times == [] and world.hub.calls == []
        assert up.view()["error"] == "state not persisted"
        world.clock.advance(REGISTER_MIN_GAP_S)
    failing[0] = False                                     # the disk recovers

    world.hub.default["register"] = HTTP(500)
    for _ in range(3):                                     # the cap still has all 3 lives
        await world.register_when_allowed(up)
    assert len(world.hub.times("register")) == 3
    assert up._register_times == world.hub.times("register")
    assert "SECRET" not in log_blob(acm_logs)


async def test_cap_config_kind_rolls_the_mark_back_and_a_later_valid_url_registers_3_times(world):
    up = await world.boot()
    settings.acm_url = ""                                  # EDGE_ACM_URL broken after start
    for _ in range(5):                                     # nothing is sent, every try is a KIND_CONFIG
        assert await up.step() == CONFIG_RECHECK_S
        assert up._register_times == []
        assert persisted(world)["register_times"] == []
        assert up.view()["error"]
    assert world.hub.calls == []
    settings.acm_url = BASE                                # a valid URL again
    world.hub.default["register"] = HTTP(500)

    for _ in range(3):
        await world.register_when_allowed(up)
    assert len(world.hub.times("register")) == 3           # all 3 lives available
    world.clock.t = world.hub.times("register")[-1] + 1440
    assert await up.step() > 0 and len(world.hub.times("register")) == 3     # the 4th is held
    assert up.view()["error"] == "http 500"


async def test_cap_sets_its_error_only_when_empty_and_the_next_ok_register_clears_it(
        world, acm_logs):
    up = await boot_with_marks(world, [T0 - 3000, T0 - 2000, T0 - 1000])
    assert up.view()["error"] == ""

    first = await up.step()
    assert up.view()["error"] == CAP_ERROR and first == near(600)
    world.clock.advance(100)
    await up.step()
    await up.step()

    assert up.view()["error"] == CAP_ERROR
    assert len([r for r in acm_records(acm_logs) if CAP_ERROR in r.getMessage()]) == 1   # logged once
    assert world.hub.calls == []
    world.clock.advance(500)                               # the oldest mark leaves the window
    await up.step()                                        # register -> pending: ok

    assert len(world.hub.calls) == 1 and up.view()["error"] == ""
    assert up.state == "pending"


@pytest.mark.parametrize("old", ["http 500", "internal: RuntimeError", "state not persisted"])
async def test_cap_does_not_overwrite_an_older_error(world, old):
    up = await boot_with_marks(world, [T0 - 30, T0 - 20, T0 - 10])
    up._set_error(old)

    await up.step()

    assert up.view()["error"] == old and world.hub.calls == []


async def test_cap_hold_wait_is_clamped_to_the_register_wait_ceiling(world, monkeypatch):
    """Defensive ceiling: with a (patched) huge window the hold is still at most 1.2 h."""
    monkeypatch.setattr(acm_uplink_module, "REGISTER_WINDOW_S", 1e7)
    up = await boot_with_marks(world, [T0 - 30, T0 - 20, T0 - 10])
    assert up._register_times == [T0 - 30, T0 - 20, T0 - 10]

    wait = await up.step()

    assert wait == near(acm_uplink_module._REGISTER_WAIT_MAX_S) and wait == near(4320)
    assert world.hub.calls == []


async def test_cap_state_is_secret_free_and_persisted_as_a_plain_list_of_floats(
        world, acm_logs):
    up = await send_three_failing_registers(world)
    world.clock.t = T0 + 2520
    await up.step()                                        # held by the cap
    await up.step()

    saved = persisted(world)
    assert type(saved["register_times"]) is list and len(saved["register_times"]) == 3
    assert all(type(t) is float for t in saved["register_times"])
    assert saved["register_times"] == sorted(saved["register_times"])
    for obj in (up.view(), up.status(), saved):
        assert no_secret(json.dumps(obj))
    assert set(up.view()) == {"state", "check_code", "code", "name", "note", "error",
                              "next_attempt_s"}
    assert no_secret(log_blob(acm_logs))
