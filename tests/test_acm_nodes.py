# -*- coding: utf-8 -*-
"""Tests for the virtual nodes of profile acm (plan acm-edge-upgrade, step 10): AcmNodes
(serial/channel mapping, per-node secrets, caps, persistence) and the announce loop of
AcmUplink (POST /pcm/v2/edge/nodes through the real AcmClient over httpx.MockTransport).

The Odoo schema is the ORACLE: the rules of the Odoo receiver are copied below (with the Odoo
file:line they come from) and EVERY announce that reaches the fake Odoo is checked against them
(`Rig.close()` re-checks all recorded calls, so a non-conforming payload fails any test that sent
one). The Odoo files are read-only references and are never imported:
  addons/pcm_core/models/pcm_node_announce.py, controllers/enroll.py (route /pcm/v2/edge/nodes),
  models/tools.py, models/pcm_node_enroll.py (project dksk_odoo).

Nothing here touches the network, the real .env or var*/ : stores live in tmp_path, the transport
is a MockTransport, clock/jitter are fakes (conftest._no_real_network turns any real socket red)."""
import asyncio
import hashlib
import json
import logging
import random
import re
import sys
import threading
from collections import deque

import httpx
import pytest

import edge_collector.ops_api as ops_api
from edge_collector import acm_identity
from edge_collector.acm_client import AcmClient, RATE_LIMIT_FLOOR_S
from edge_collector.acm_nodes import (
    AcmNodes, Announce, KV_PREFIX, KV_SECRETS, VIEW_NODES_MAX, _SEEN_CAP, sanitize_channel)
from edge_collector.acm_uplink import (
    ANNOUNCE_BATCH, ANNOUNCE_CHECK_S, ANNOUNCE_RESEND_S, ANNOUNCE_STOPPED_S, AcmUplink,
    CONFIG_RECHECK_S, LOOP_ERROR_SLEEP_S)
from edge_collector.config import settings
from edge_collector.store import Store

from test_acm_enrol import (  # noqa: F401  (shared fakes; autouse _idle_loop keeps the enrol loop idle)
    ACT, CONN, GARBAGE, HTTP, PEND, R, REFUSE, REJ, REV, REAL_LOOP, Clock, Rand,
    _idle_loop, anyio_backend)
from test_acm_enrol_ui import make_rig  # noqa: F401  (fixture used by the /ops tests)
from test_smt_uplink import _make_agent

pytestmark = pytest.mark.anyio

BASE = "https://odoo.test"
REAL_ANNOUNCE_LOOP = AcmUplink._announce_loop        # captured BEFORE any fixture patches it
NODES_LOGGER = "edge_collector.acm_nodes"

# ----------------------------------------------------------------------
# Oracle: the Odoo receiver's rules (copied, not imported)
# ----------------------------------------------------------------------
IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")   # pcm_core/models/tools.py:26
IDENT_MAX = 64                                            # tools.py:27
KEY_RE = re.compile(r"^[a-z][a-z0-9_]*$")                 # tools.py:19
KEY_MAX = 64                                              # tools.py:20
HASH_RE = re.compile(r"^[0-9a-f]{64}$")                   # pcm_node_enroll.py:32
MAX_BATCH = 50                                            # pcm_node_announce.py:55
MAX_SERIALS = 5000                                        # pcm_node_announce.py:56
CHANNEL_KINDS = ("measure", "event", "state", "image", "command")   # pcm_node_announce.py:58
CHANNEL_DTYPES = ("float", "int", "bool", "str")                    # pcm_node_announce.py:59


def odoo_serial(value):
    """pcm_node_announce.py:63-66 `_serial` (fullmatch: stricter than Odoo's `$`, which also
    accepts a trailing newline)."""
    return (isinstance(value, str) and len(value) <= IDENT_MAX
            and IDENT_RE.fullmatch(value) is not None)


def odoo_key(value):
    """pcm_node_announce.py:236 (channel code rule)."""
    return (isinstance(value, str) and len(value) <= KEY_MAX
            and KEY_RE.fullmatch(value) is not None)


def odoo_text(value, limit=64):
    """pcm_node_enroll.py:36-41 `_text`."""
    if not isinstance(value, str):
        return False
    value = "".join(c for c in value if c.isprintable()).strip()
    return value[:limit] or False


def assert_entry(e):
    assert isinstance(e, dict)
    assert set(e) <= {"serial", "secret_sha256", "birth", "meta", "seen"}
    assert odoo_serial(e["serial"]), e["serial"]
    assert isinstance(e["secret_sha256"], str) and HASH_RE.fullmatch(e["secret_sha256"])
    birth = e["birth"]
    assert isinstance(birth, dict) and set(birth) <= {"fw", "board"}     # pcm_node_announce.py:192-196
    for value in birth.values():
        assert isinstance(value, str) and odoo_text(value, 64) == value
    meta = e["meta"]
    assert isinstance(meta, dict)
    assert isinstance(meta["name"], str) and meta["name"] and len(meta["name"]) <= 64
    assert odoo_text(meta["name"], 64) == meta["name"]                   # _text(description["name"], 64)
    codes = []
    for row in meta["channels"]:                                          # :208-211, :231-257
        assert isinstance(row, dict) and odoo_key(row["code"]), row
        assert row["kind"] in CHANNEL_KINDS and row["dtype"] in CHANNEL_DTYPES
        # the edge only ever announces measurement channels (Odoo turns a seen kind "command"
        # into a COMMAND channel, pcm_node_announce.py:215-217: never allowed to be produced here)
        assert (row["kind"], row["dtype"]) == ("measure", "float")
        assert isinstance(row["label"], str) and len(row["label"]) <= 128
        assert row["label"] == "" or odoo_text(row["label"], 128) == row["label"]
        codes.append(row["code"])
    assert len(set(codes)) == len(codes)
    seen = e["seen"]                                                      # :212-219
    assert isinstance(seen, dict) and set(seen) == set(codes)
    for code, hint in seen.items():
        assert odoo_key(code) and isinstance(hint, dict)
        assert hint["kind"] in CHANNEL_KINDS and hint["dtype"] in CHANNEL_DTYPES
        assert hint == {"kind": "measure", "dtype": "float"}
    json.dumps(e, allow_nan=False)


def assert_on_disk(path, entries):
    """Persist-before-use (step 11 builds wire rows from these names): every serial, channel
    code and label an announce carries is already on disk, read through a RE-OPENED Store."""
    nodes, chmap = Store(path).acm_nodes_load()
    acm_of = {row[0]: row[1] for row in nodes}
    raw_of = {}                                                 # raw serial -> {code: raw channel}
    for serial, raw, code in chmap:
        raw_of.setdefault(serial, {})[code] = raw
    for e in entries:
        serial = e["meta"]["name"]                              # the raw serial (<= 64 chars)
        assert acm_of.get(serial) == e["serial"], serial
        codes = [c["code"] for c in e["meta"]["channels"]]
        assert set(codes) == set(raw_of.get(serial, {})) == set(e["seen"]), serial
        for c in e["meta"]["channels"]:
            assert c["label"] == (odoo_text(raw_of[serial][c["code"]], 128) or ""), c


def assert_call(params):
    """controllers/enroll.py:243-270 (route checks) + pcm_node_announce.py:94-97."""
    assert set(params) == {"key", "serials", "nodes"}
    assert isinstance(params["key"], str) and params["key"]
    serials, nodes = params["serials"], params["nodes"]
    assert isinstance(serials, list) and len(serials) <= MAX_SERIALS
    assert isinstance(nodes, list) and len(nodes) <= MAX_BATCH
    assert all(odoo_serial(s) for s in serials) and len(set(serials)) == len(serials)
    for entry in nodes:
        assert_entry(entry)
        assert entry["serial"] in serials
    assert len({e["serial"] for e in nodes}) == len(nodes)


# ----------------------------------------------------------------------
# environment, fakes
# ----------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _env(monkeypatch):
    settings.acm_url = BASE
    settings.acm_name = "Line 1 edge"
    settings.acm_contact = "ops@example.test"
    settings.edge_name = ""
    settings.edge_code = "EDGE-ABCD1234"
    settings.acm_serial_prefix = ""
    settings.acm_max_nodes = 200
    settings.acm_max_channels = 64
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "mid-123")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "192.168.1.5")
    monkeypatch.setattr("socket.gethostname", lambda: "edge-host")


@pytest.fixture(autouse=True)
def _idle_announce(monkeypatch):
    """By default start() does NOT run the real announce loop: tests call `announce_step()` by
    hand. The loop/stop tests put REAL_ANNOUNCE_LOOP (and REAL_LOOP) back."""
    async def idle(self):
        await self._stopping.wait()

    monkeypatch.setattr(AcmUplink, "_announce_loop", idle)


@pytest.fixture(autouse=True)
def _log_level(caplog):
    caplog.set_level(logging.DEBUG)
    caplog.set_level(logging.DEBUG, logger="edge.acm_uplink")
    caplog.set_level(logging.DEBUG, logger=NODES_LOGGER)


def node_warnings(caplog):
    return [r for r in caplog.records if r.name == NODES_LOGGER and r.levelno == logging.WARNING]


def log_blob(caplog):
    fmt = logging.Formatter()
    parts = []
    for r in caplog.records:
        parts += [r.name, r.getMessage(), repr(r.args), str(r.exc_text)]
        if r.exc_info:
            parts.append(fmt.formatException(r.exc_info))
    return "\n".join(parts)


class Env:
    """AcmNodes over a file Store; `reopen()` = a process restart on the same SQLite file."""

    def __init__(self, tmp_path, name="n.db"):
        self.path = tmp_path / name
        self.clock = Clock()
        self.store = Store(self.path)
        self.nodes = AcmNodes(self.store, clock=self.clock)

    def reopen(self):
        self.store = Store(self.path)
        self.nodes = AcmNodes(self.store, clock=self.clock)
        return self.nodes


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


def observe_many(nodes, count, channels=("a",), prefix="N"):
    serials = ["%s%04d" % (prefix, i) for i in range(count)]
    for serial in serials:
        for ch in channels:
            nodes.observe(serial, ch)
    return serials


def mapping(nodes, acm_serial):
    """raw channel name (label) -> Odoo code, as the announce carries it."""
    entry = next(e for e in nodes.prepare().entries if e["serial"] == acm_serial)
    return {c["label"]: c["code"] for c in entry["meta"]["channels"]}


def saved_secrets(store):
    return store.kv_get(KV_SECRETS)


class Odoo:
    """Fake Odoo V2: /register and /status answer `register`/`status`; /nodes pops `script` else
    answers `created` for every node of the call. Every /nodes call is recorded as (time, params)."""

    def __init__(self, clock):
        self.clock = clock
        self.calls = []
        self.script = deque()
        self.register = ACT
        self.status = ACT
        self.on_nodes = None

    def __call__(self, request):
        route = request.url.path.rsplit("/", 1)[1]
        if route == "register":
            return self.register(request)
        if route == "status":
            return self.status(request)
        assert request.url.path == "/pcm/v2/edge/nodes", request.url.path
        body = json.loads(request.content)
        assert body["jsonrpc"] == "2.0" and body["method"] == "call"
        self.calls.append((self.clock(), body["params"]))
        if self.on_nodes is not None:
            self.on_nodes(body["params"])
        reply = self.script.popleft() if self.script else self.echo
        return reply(request)

    @staticmethod
    def answers(mapping_):
        return R({"ok": True, "result": mapping_, "missing": [], "meta": {}})

    @staticmethod
    def echo(request):
        nodes = json.loads(request.content)["params"]["nodes"]
        return Odoo.answers({n["serial"]: "created" for n in nodes})(request)

    def sizes(self):
        return [len(p["nodes"]) for _, p in self.calls]


class Rig:
    def __init__(self, tmp_path, rand="one", sub="acm.db"):
        self.path = tmp_path / sub
        self.clock = Clock()
        self.rand = Rand(rand)
        self.store = Store(self.path)
        self.odoo = Odoo(self.clock)
        self.up = AcmUplink(
            self.store, clock=self.clock, rand=self.rand,
            client_factory=lambda: AcmClient(transport=httpx.MockTransport(self.odoo)))
        self.nodes = self.up.nodes

    async def start(self, enrol=True):
        """Boot; `enrol` also runs the register step (the fake Odoo's `register` reply decides the
        state: ACT -> active)."""
        await self.up.start()
        if enrol:
            await self.up.step()
        self.rand.calls.clear()

    async def step(self):
        return await self.up.announce_step()

    async def close(self):
        await self.up.stop()
        for _, params in self.odoo.calls:                 # oracle over EVERY call this test made
            assert_call(params)


@pytest.fixture
async def make_acm(tmp_path):
    rigs = []

    def build(**kw):
        kw.setdefault("sub", "acm%d.db" % len(rigs))
        rig = Rig(tmp_path, **kw)
        rigs.append(rig)
        return rig

    yield build
    for rig in rigs:
        await rig.close()


# ======================================================================
# 1 + 2. Odoo schema conformance and the wire call
# ======================================================================
def test_announce_entries_conform_to_the_odoo_schema(env):
    settings.acm_serial_prefix = "EDGE-"
    raws = ["Temp", "temp-1", "1abc", "日本語", "A B", "x" * 100, "İ", "_x", "ok_name", "x" * 128,
            "a\nb", "t\x00", "\t x ", "​z"]            # non-printable raws: the label is cleaned
    for serial in ("68EE8F4F06A8", "node.1", "N-2", "a" * 59):
        for raw in raws:
            env.nodes.observe(serial, raw)
    env.nodes.observe("lonely", "a")

    announce = env.nodes.prepare()

    assert announce is not None and len(announce.entries) == 5
    assert announce.serials == [e["serial"] for e in announce.entries]
    assert all(s.startswith("EDGE-") for s in announce.serials)
    for entry in announce.entries:
        assert_entry(entry)
    assert announce.serials == sorted(announce.serials)
    assert sum(len(e["meta"]["channels"]) for e in announce.entries) == 4 * len(raws) + 1
    assert_on_disk(env.path, announce.entries)                  # persist-before-use (step 11)


def test_every_name_in_an_announce_is_on_disk_after_prepare_and_after_each_change(env):
    observe_many(env.nodes, 3, channels=("Temp", "temp-1", "A B", "a\nb", "日本語"))
    first = env.nodes.prepare()
    assert_on_disk(env.path, first.entries)

    env.nodes.observe("N0001", "late channel")                 # a later channel and a later node
    env.nodes.observe("NEW", "x")
    second = env.nodes.prepare()
    assert second is not first and len(second.entries) == 4
    assert_on_disk(env.path, second.entries)
    assert_on_disk(env.path, env.reopen().prepare().entries)    # and the restart rebuilds the same


def test_a_successful_flush_clears_the_dirty_lists_and_a_second_flush_writes_nothing(
        env, monkeypatch):
    real = env.store.acm_nodes_save
    saves = []
    monkeypatch.setattr(env.store, "acm_nodes_save",
                        lambda nodes, chmap: (saves.append((list(nodes), list(chmap))),
                                              real(nodes, chmap))[1])
    env.nodes.observe("N", "a")
    env.nodes.observe("N", "b")

    assert env.nodes.flush() is True
    assert len(saves) == 1 and len(saves[0][0]) == 1 and len(saves[0][1]) == 2
    assert env.nodes.flush() is True and env.nodes.flush() is True
    assert len(saves) == 1                                       # nothing new: nothing written

    env.nodes.observe("N", "c")
    assert env.nodes.flush() is True
    assert len(saves) == 2 and [row[1] for row in saves[1][1]] == ["c"]   # only the new channel


def test_digest_is_stable_and_changes_with_the_content(env):
    env.nodes.observe("N1", "a")
    first = env.nodes.prepare()
    env.clock.advance(100)
    env.nodes.observe("N1", "a")                 # a reading changes last_seen only
    assert env.nodes.prepare().digest == first.digest

    env.nodes.observe("N1", "b")                 # a new channel
    second = env.nodes.prepare()
    env.nodes.observe("N2", "a")                 # a new node
    third = env.nodes.prepare()

    assert len({first.digest, second.digest, third.digest}) == 3


async def test_wire_request_is_json_rpc_params_key_serials_nodes_and_answer_shape(make_acm):
    rig = make_acm()
    seen = []
    rig.odoo.on_nodes = seen.append
    await rig.start()
    observe_many(rig.nodes, 2, channels=("Temp", "hum"))
    rig.odoo.script.append(Odoo.answers({"N0000": "created", "N0001": "updated"}))

    delay = await rig.step()

    assert delay == ANNOUNCE_CHECK_S
    assert len(rig.odoo.calls) == 1
    params = rig.odoo.calls[0][1]
    assert set(params) == {"key", "serials", "nodes"} and params["key"] == rig.up.identity.key
    assert params["serials"] == ["N0000", "N0001"]
    assert [e["serial"] for e in params["nodes"]] == ["N0000", "N0001"]
    answers = {i["serial"]: i["answer"] for i in rig.up.nodes_view()["items"]}
    assert answers == {"N0000": "created", "N0001": "updated"}
    assert rig.up.nodes_view()["announce"]["state"] == "ok"


# ======================================================================
# 3. channel sanitiser + collisions + persistence
# ======================================================================
@pytest.mark.parametrize("raw,expected", [
    ("Temp", "temp"), ("temp-1", "temp_1"), ("A B", "a_b"), ("1abc", "c_1abc"),
    ("", "c_"), ("_x", "c__x"), ("x" * 100, "x" * 64), ("9" * 100, "c_" + "9" * 62),
    ("é", "c__"), ("ß", "c__"), ("日本語", "c_" + "___"),
    ("İ", "i_"),                       # lower() of U+0130 is 'i' + combining dot -> i + '_'
    ("K", "k"),                   # Kelvin sign folds to ASCII k
    ("x\x00y\n", "x_y_"), ("\ud800", "c__"), ("a.b/c", "a_b_c"), ("ok_1", "ok_1"),
])
def test_sanitize_channel_table(raw, expected):
    assert sanitize_channel(raw) == expected


def test_sanitize_channel_always_matches_the_odoo_code_rule():
    rng = random.Random(1234)
    alphabet = ["a", "Z", "0", "_", "-", " ", "é", "İ", "K", "日", "\x00", "\n", "😀", "ß", "."]
    corpus = ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, 150))) for _ in range(500)]
    for raw in corpus + ["\ud800", "a\udfffb"]:
        code = sanitize_channel(raw)
        assert re.fullmatch(r"[a-z][a-z0-9_]{0,63}", code), (raw, code)
        assert odoo_key(code)


def test_collisions_get_stable_numeric_suffixes_and_stay_unique_per_node(env):
    for raw in ("A b", "a-b", "a_b"):
        env.nodes.observe("N", raw)

    assert mapping(env.nodes, "N") == {"A b": "a_b", "a-b": "a_b_2", "a_b": "a_b_3"}

    # the clip keeps the TOTAL length <= 64 and every name unique
    for i in range(12):
        env.nodes.observe("L", "x" * (70 + i))
    codes = sorted(mapping(env.nodes, "L").values())
    assert len(set(codes)) == 12 and all(odoo_key(c) and len(c) <= 64 for c in codes)
    assert "x" * 64 in codes and "x" * 62 + "_2" in codes and "x" * 61 + "_10" in codes
    assert "x" * 61 + "_12" in codes


def test_the_same_channel_name_in_two_nodes_is_not_suffixed(env):
    env.nodes.observe("N1", "Temp")
    env.nodes.observe("N2", "Temp")

    assert mapping(env.nodes, "N1") == {"Temp": "temp"} == mapping(env.nodes, "N2")


def test_suffixing_is_first_come_and_persisted_across_restart_and_other_order(env):
    for raw in ("A b", "a-b"):
        env.nodes.observe("N", raw)
    first = mapping(env.nodes, "N")
    assert env.nodes.flush()

    reopened = env.reopen()
    for raw in ("a-b", "A b", "a.b"):                    # other order + a new colliding raw
        reopened.observe("N", raw)
    second = mapping(reopened, "N")

    assert first == {"A b": "a_b", "a-b": "a_b_2"}
    assert second == {"A b": "a_b", "a-b": "a_b_2", "a.b": "a_b_3"}
    assert len(set(second.values())) == 3
    assert reopened.flush()
    nodes, chmap = Store(env.path).acm_nodes_load()
    assert sorted(c[1:] for c in chmap) == [("A b", "a_b"), ("a-b", "a_b_2"), ("a.b", "a_b_3")]


# ======================================================================
# 4. serials
# ======================================================================
def test_prefix_is_applied(env):
    settings.acm_serial_prefix = "EDGE1-"
    env.nodes.observe("N1", "a")

    assert [e["serial"] for e in env.nodes.prepare().entries] == ["EDGE1-N1"]
    assert env.store.kv_get(KV_PREFIX) == {"prefix": "EDGE1-"}


def test_prefix_is_frozen_at_the_first_prepare_and_warns_once(env, caplog):
    settings.acm_serial_prefix = "A-"
    env.nodes.observe("N1", "a")
    assert [e["serial"] for e in env.nodes.prepare().entries] == ["A-N1"]

    settings.acm_serial_prefix = "B-"                     # operator edits .env later
    env.nodes.observe("N2", "a")                          # a node first seen AFTER the change
    for _ in range(3):
        serials = [e["serial"] for e in env.nodes.prepare().entries]

    assert serials == ["A-N1", "A-N2"]
    assert len([r for r in node_warnings(caplog) if "EDGE_ACM_SERIAL_PREFIX" in r.getMessage()]) == 1
    assert env.store.kv_get(KV_PREFIX) == {"prefix": "A-"}

    settings.acm_serial_prefix = "C-"                     # ...and after a restart
    reopened = env.reopen()
    reopened.observe("N3", "a")
    assert [e["serial"] for e in reopened.prepare().entries] == ["A-N1", "A-N2", "A-N3"]
    nodes, _ = Store(env.path).acm_nodes_load()
    assert {row[0]: row[1] for row in nodes} == {"N1": "A-N1", "N2": "A-N2", "N3": "A-N3"}


@pytest.mark.parametrize("prefix,serial", [
    ("", ""), ("", "-x"), ("", "a b"), ("", "x" * 65), ("", "a\n"), ("", "é1"), ("", "\ud800"),
    ("P" * 16, "x" * 49),                                  # 16 + 49 = 65 > 64
])
def test_invalid_serial_is_dropped_counted_once_logged_once_and_never_stored(
        env, caplog, prefix, serial):
    settings.acm_serial_prefix = prefix

    for _ in range(50):
        env.nodes.observe(serial, "a")

    assert env.nodes.invalid == 1
    assert len(node_warnings(caplog)) == 1
    assert env.nodes.view()["total"] == 0
    assert env.nodes.flush()
    assert Store(env.path).acm_nodes_load() == ([], [])
    assert "\n" not in node_warnings(caplog)[0].getMessage()


def test_serial_at_the_length_limit_is_accepted(env):
    settings.acm_serial_prefix = "P" * 16
    env.nodes.observe("x" * 48, "a")                       # 16 + 48 = 64

    assert env.nodes.invalid == 0
    assert [len(e["serial"]) for e in env.nodes.prepare().entries] == [64]


@pytest.mark.parametrize("serial,ch", [
    (5, "a"), (None, "a"), (b"x", "a"), (["x"], "a"), ("S", 5), ("S", None), ("S", b"a"),
])
def test_non_string_serial_or_channel_is_counted_once_and_creates_no_node(env, serial, ch):
    for _ in range(20):
        env.nodes.observe(serial, ch)

    assert env.nodes.invalid == 1 and env.nodes.view()["total"] == 0


def test_a_prefix_that_makes_an_already_seen_serial_too_long_is_marked_invalid_locally(env):
    env.nodes.observe("x" * 60, "a")
    env.nodes.observe("ok", "a")
    settings.acm_serial_prefix = "AAAAAAAA"               # before the first prepare: not frozen yet

    announce = env.nodes.prepare()

    assert [e["serial"] for e in announce.entries] == ["AAAAAAAAok"]
    items = {i["serial"]: i for i in env.nodes.view()["items"]}
    assert items["x" * 60]["answer"] == "invalid" and items["x" * 60]["acm_serial"] == ""
    assert env.nodes.invalid == 1


@pytest.mark.parametrize("prefix", ["-bad", "a b", "P" * 17, "é"])
async def test_invalid_prefix_in_settings_means_nothing_is_prepared_or_sent(make_acm, prefix):
    rig = make_acm()
    await rig.start()
    rig.nodes.observe("N1", "a")
    settings.acm_serial_prefix = prefix

    assert rig.nodes.prepare() is None
    delay = await rig.step()

    assert rig.odoo.calls == [] and delay == LOOP_ERROR_SLEEP_S
    assert rig.up.nodes_view()["announce"]["error"] == "nodes: not ready"
    assert rig.store.kv_get(KV_PREFIX) is None


# ======================================================================
# 5. caps
# ======================================================================
def test_node_cap_drops_new_nodes_counts_and_logs_once_per_serial(env, caplog):
    settings.acm_max_nodes = 3

    for _ in range(40):
        observe_many(env.nodes, 5)

    view = env.nodes.view()
    assert view["total"] == 3 and env.nodes.dropped_nodes == 2 and env.nodes.invalid == 0
    assert len(node_warnings(caplog)) == 2


@pytest.mark.parametrize("configured,expected_total", [(10000, 5000), (0, 1)])
def test_node_cap_is_clamped_to_1_and_5000(env, configured, expected_total):
    settings.acm_max_nodes = configured

    observe_many(env.nodes, 5001 if configured > 5000 else 3)

    assert env.nodes.view()["total"] == expected_total
    assert env.nodes.dropped_nodes == (1 if configured > 5000 else 2)


def test_channel_cap_drops_new_channels_counts_once_and_keeps_existing_working(env, caplog):
    settings.acm_max_channels = 2

    for _ in range(50):
        for ch in ("c1", "c2", "c3", "c4"):
            env.nodes.observe("N", ch)

    assert env.nodes.view()["channels"] == 2 and env.nodes.dropped_channels == 2
    assert len(node_warnings(caplog)) == 2
    assert set(mapping(env.nodes, "N")) == {"c1", "c2"}


def test_lowering_the_caps_keeps_existing_nodes_and_channels_working(env):
    observe_many(env.nodes, 3, channels=("c1", "c2", "c3"))
    assert env.nodes.flush()
    settings.acm_max_nodes = 1
    settings.acm_max_channels = 1

    reopened = env.reopen()
    observe_many(reopened, 3, channels=("c1", "c2", "c3"))     # all already known
    reopened.observe("N0009", "c1")                            # a new node: over the cap now

    assert reopened.dropped_nodes == 1 and reopened.dropped_channels == 0
    assert reopened.view()["total"] == 3 and reopened.view()["channels"] == 9


def test_seen_cap_stops_counting_and_sets_overflow(env, caplog):
    for i in range(_SEEN_CAP):
        env.nodes.observe("-%d" % i, "a")
    assert env.nodes.invalid == _SEEN_CAP and env.nodes.overflow is False

    env.nodes.observe("-extra", "a")                           # the 1025th distinct key
    env.nodes.observe("-0", "a")                               # a key already counted

    assert env.nodes.invalid == _SEEN_CAP and env.nodes.overflow is True
    assert env.nodes.view()["overflow"] is True
    assert len(node_warnings(caplog)) == _SEEN_CAP


@pytest.mark.parametrize("ch,accepted", [("", False), ("c" * 129, False), ("c" * 128, True)])
def test_channel_length_limits(env, ch, accepted):
    env.nodes.observe("N", ch)

    assert (env.nodes.view()["channels"] == 1) is accepted
    assert env.nodes.invalid == (0 if accepted else 1)


@pytest.mark.parametrize("bad", ["\ud800", "ab\udc00cd", "\ud83d"])
def test_lone_surrogate_channel_never_reaches_sqlite_poison_batch_regression(env, caplog, bad):
    """Regression: a lone surrogate bound to executemany raises UnicodeEncodeError and the whole
    batch would fail on EVERY retry (.python-skill Sqlite-Lone-Surrogate-Bind-Poison-Batch)."""
    for _ in range(100):
        env.nodes.observe("N", bad)
    env.nodes.observe("N", "good")
    env.nodes.observe("M", "other")

    assert env.nodes.flush() is True                           # would be False for ever without the guard
    assert env.nodes.flush() is True
    nodes, chmap = Store(env.path).acm_nodes_load()
    assert sorted((c[0], c[1]) for c in chmap) == [("M", "other"), ("N", "good")]
    assert {n[0] for n in nodes} == {"N", "M"}
    assert env.nodes.invalid == 1 and len(node_warnings(caplog)) == 1
    log_blob(caplog).encode("utf-8")                           # the log line itself is encodable


# ======================================================================
# 6. secrets
# ======================================================================
def test_secret_is_generated_once_persisted_and_stable_across_prepare_and_restart(env):
    env.nodes.observe("N1", "a")

    first = env.nodes.prepare()
    secret = saved_secrets(env.store)["N1"]
    again = env.nodes.prepare()
    reopened = env.reopen()
    after_restart = reopened.prepare()

    assert re.fullmatch(r"[0-9a-f]{64}", secret)
    sha = hashlib.sha256(secret.encode("ascii")).hexdigest()
    for announce in (first, again, after_restart):
        assert announce.entries[0]["secret_sha256"] == sha
    assert saved_secrets(env.store) == {"N1": secret}
    assert first.digest == again.digest == after_restart.digest


def test_secrets_are_per_node_and_distinct(env):
    observe_many(env.nodes, 5)
    env.nodes.prepare()

    values = list(saved_secrets(env.store).values())

    assert len(values) == 5 and len(set(values)) == 5


async def test_secret_is_on_disk_before_the_request_leaves(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 3)
    on_disk_when_sent = []

    def at_send(params):
        reopened = Store(rig.path)                             # what a crash right now would keep
        stored = reopened.kv_get(KV_SECRETS) or {}
        on_disk_when_sent.append({
            e["serial"]: hashlib.sha256(stored.get(e["serial"], "").encode()).hexdigest()
            == e["secret_sha256"] for e in params["nodes"]})

    rig.odoo.on_nodes = at_send
    await rig.step()

    assert on_disk_when_sent == [{"N0000": True, "N0001": True, "N0002": True}]


async def test_every_serial_and_channel_name_is_on_disk_when_each_chunk_leaves(make_acm):
    rig = make_acm()
    await rig.start()
    settings.acm_serial_prefix = "E-"
    observe_many(rig.nodes, 25, channels=("Temp", "A B", "a-b", "x\ny"))   # 2 chunks (20 + 5)
    checked, errors = [], []

    def at_send(params):
        try:                                                    # what a crash right now would keep
            assert_on_disk(rig.path, params["nodes"])
        except AssertionError as e:                             # not swallowed by the HTTP client
            errors.append(e)
        checked.append(len(params["nodes"]))

    rig.odoo.on_nodes = at_send
    await rig.step()

    assert checked == [20, 5] and errors == []


def test_kill_after_prepare_before_send_keeps_the_same_secret(env):
    env.nodes.observe("N1", "a")
    sha = env.nodes.prepare().entries[0]["secret_sha256"]       # "crash" here: nothing was sent

    restarted = env.reopen()

    assert restarted.prepare().entries[0]["secret_sha256"] == sha


async def test_the_secret_value_is_in_no_payload_view_repr_or_log(make_acm, caplog):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 3, channels=("a", "b"))
    rig.odoo.script.extend([HTTP(503), Odoo.answers({"N0000": "refused", "N0001": "claim"})])
    await rig.step()                                            # failure path
    await rig.step()                                            # answers path (refused/claim warnings)
    rig.nodes.prepare()
    announce = rig.nodes.prepare()
    secrets_ = list(saved_secrets(rig.store).values())
    assert len(secrets_) == 3

    surfaces = {
        "payload": json.dumps(rig.odoo.calls),
        "view": json.dumps(rig.nodes.view()),
        "nodes_view": json.dumps(rig.up.nodes_view()),
        "view_uplink": json.dumps(rig.up.view()),
        "repr nodes": repr(rig.nodes),
        "repr announce": repr(announce),
        "repr uplink": repr(rig.up),
        "logs": log_blob(caplog),
    }
    for name, text in surfaces.items():
        for secret in secrets_:
            assert secret not in text, name
    assert all(hashlib.sha256(s.encode()).hexdigest() in surfaces["payload"] for s in secrets_)


@pytest.mark.parametrize("corrupt", [["a", "b"], "garbage", 5])
async def test_corrupt_secrets_row_fails_closed_without_regenerating(make_acm, corrupt):
    rig = make_acm()
    await rig.start()
    rig.store.kv_set(KV_SECRETS, corrupt)
    observe_many(rig.nodes, 2)

    assert rig.nodes.prepare() is None
    delay = await rig.step()
    rig.clock.advance(1000)
    assert await rig.step() == LOOP_ERROR_SLEEP_S

    assert rig.odoo.calls == [] and delay == LOOP_ERROR_SLEEP_S
    assert rig.store.kv_get(KV_SECRETS) == corrupt              # NOT regenerated, NOT overwritten


def test_kv_set_failure_for_the_secrets_means_no_announce_and_nothing_cached(env, monkeypatch):
    env.nodes.observe("N1", "a")
    real = env.store.kv_set

    def failing(key, value):
        if key == KV_SECRETS:
            raise OSError("disk full")
        real(key, value)

    monkeypatch.setattr(env.store, "kv_set", failing)
    assert env.nodes.prepare() is None
    assert saved_secrets(env.store) is None

    monkeypatch.setattr(env.store, "kv_set", real)
    announce = env.nodes.prepare()                              # recovered: the secret on disk is the one used
    stored = saved_secrets(env.store)["N1"]
    assert announce.entries[0]["secret_sha256"] == hashlib.sha256(stored.encode()).hexdigest()


def test_kv_set_failure_for_the_prefix_means_no_announce(env, monkeypatch):
    env.nodes.observe("N1", "a")
    monkeypatch.setattr(env.store, "kv_set", lambda key, value: (_ for _ in ()).throw(OSError("x")))

    assert env.nodes.prepare() is None
    assert env.store.kv_get(KV_PREFIX) is None


def test_failed_save_keeps_rows_dirty_and_retries_without_loss_or_duplicates(env, monkeypatch):
    real = env.store.acm_nodes_save
    attempts = []

    def failing(nodes, chmap):
        attempts.append((len(list(nodes)), len(list(chmap))))
        raise OSError("disk full")

    observe_many(env.nodes, 2, channels=("a", "b"))
    monkeypatch.setattr(env.store, "acm_nodes_save", failing)
    assert env.nodes.flush() is False
    assert env.nodes.prepare() is None                          # not ready while the disk refuses
    observe_many(env.nodes, 1, channels=("c",), prefix="M")     # discoveries keep arriving meanwhile
    assert env.nodes.flush() is False

    monkeypatch.setattr(env.store, "acm_nodes_save", real)
    assert env.nodes.flush() is True
    assert env.nodes.flush() is True

    nodes, chmap = Store(env.path).acm_nodes_load()
    assert sorted(n[0] for n in nodes) == ["M0000", "N0000", "N0001"]
    assert sorted(c[:2] for c in chmap) == [
        ("M0000", "c"), ("N0000", "a"), ("N0000", "b"), ("N0001", "a"), ("N0001", "b")]
    assert env.nodes.prepare() is not None
    assert attempts and all(a[0] >= 1 for a in attempts)


# ======================================================================
# 7. announce loop
# ======================================================================
@pytest.mark.parametrize("which", ["new", "pending", "rejected", "revoked"])
async def test_nothing_is_sent_while_not_active_but_nodes_are_still_flushed(make_acm, which):
    rig = make_acm()
    rig.odoo.register = {"new": None, "pending": PEND, "rejected": REJ, "revoked": REV}[which]
    await rig.start(enrol=which != "new")
    observe_many(rig.nodes, 3)

    delays = [await rig.step() for _ in range(3)]

    assert rig.up.state == which
    assert rig.odoo.calls == [] and delays == [ANNOUNCE_CHECK_S] * 3
    assert sorted(n[0] for n in Store(rig.path).acm_nodes_load()[0]) == ["N0000", "N0001", "N0002"]
    assert rig.up.nodes_view()["announce"]["state"] == "waiting"


async def test_nothing_is_sent_with_zero_nodes_then_the_first_send_when_a_node_appears(make_acm):
    rig = make_acm()
    await rig.start()

    assert await rig.step() == ANNOUNCE_CHECK_S and rig.odoo.calls == []
    assert rig.up.nodes_view()["announce"]["state"] == "idle"
    rig.nodes.observe("N1", "a")
    assert await rig.step() == ANNOUNCE_CHECK_S

    assert len(rig.odoo.calls) == 1 and rig.odoo.calls[0][1]["serials"] == ["N1"]


async def test_120_nodes_go_in_chunks_of_20_each_carrying_all_serials(make_acm):
    rig = make_acm()
    await rig.start()
    serials = observe_many(rig.nodes, 120)

    await rig.step()

    assert ANNOUNCE_BATCH == 20 and ANNOUNCE_BATCH <= MAX_BATCH
    assert rig.odoo.sizes() == [20] * 6
    for _, params in rig.odoo.calls:
        assert params["serials"] == serials                    # ALL 120 on every chunk
    sent = [e["serial"] for _, p in rig.odoo.calls for e in p["nodes"]]
    assert sent == serials and len(set(sent)) == 120
    answers = [i["answer"] for i in rig.up.nodes_view()["items"]]
    assert answers == ["created"] * 120


@pytest.mark.parametrize("count,sizes", [(1, [1]), (20, [20]), (21, [20, 1]), (40, [20, 20]),
                                         (41, [20, 20, 1])])
async def test_announce_chunk_boundaries_are_multiples_of_20(make_acm, count, sizes):
    rig = make_acm()
    await rig.start()
    serials = observe_many(rig.nodes, count)

    await rig.step()

    assert rig.odoo.sizes() == sizes
    assert all(p["serials"] == serials for _, p in rig.odoo.calls)


async def test_5000_nodes_go_in_250_calls_of_20_each_carrying_all_5000_serials(make_acm):
    rig = make_acm()
    await rig.start()
    settings.acm_max_nodes = 10000                              # clamped to the 5000-serial limit
    observe_many(rig.nodes, 5000)

    await rig.step()

    assert len(rig.odoo.calls) == 250
    assert all(len(p["serials"]) == 5000 and len(p["nodes"]) == 20 for _, p in rig.odoo.calls)


async def test_unchanged_digest_is_not_resent_before_600s_but_is_at_600s(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 2)
    await rig.step()
    t_ok = rig.clock()

    rig.clock.t = t_ok + ANNOUNCE_RESEND_S - 1
    assert await rig.step() == ANNOUNCE_CHECK_S
    assert len(rig.odoo.calls) == 1
    rig.nodes.observe("N0000", "a")                             # a plain reading: still unchanged
    assert await rig.step() == ANNOUNCE_CHECK_S and len(rig.odoo.calls) == 1

    rig.clock.t = t_ok + ANNOUNCE_RESEND_S
    await rig.step()
    assert len(rig.odoo.calls) == 2 and ANNOUNCE_RESEND_S == 600.0


@pytest.mark.parametrize("change", ["node", "channel"])
async def test_a_new_node_or_channel_is_sent_immediately(make_acm, change):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 2)
    await rig.step()
    rig.clock.advance(1)

    rig.nodes.observe("N9999" if change == "node" else "N0000", "new_ch")
    await rig.step()

    assert len(rig.odoo.calls) == 2
    names = {c["code"] for e in rig.odoo.calls[1][1]["nodes"] for c in e["meta"]["channels"]}
    assert "new_ch" in names


async def test_a_backward_clock_jump_resends(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    await rig.step()

    rig.clock.advance(-3600)
    await rig.step()

    assert len(rig.odoo.calls) == 2


@pytest.mark.parametrize("mode,factor", [("one", 1.0), ("lo", 0.8), ("hi", 1.2)])
async def test_transient_errors_back_off_10_to_300_with_jitter_and_resend_everything(
        make_acm, mode, factor):
    rig = make_acm(rand=mode)
    await rig.start()
    observe_many(rig.nodes, 3)
    rig.odoo.script.extend([HTTP(503), HTTP(503), CONN, HTTP(503), HTTP(503), HTTP(503),
                            HTTP(503)])

    delays = [await rig.step() for _ in range(7)]

    assert delays == pytest.approx([f * factor for f in (10, 20, 40, 80, 160, 300, 300)])
    assert set(rig.rand.calls) == {(0.8, 1.2)}
    assert len(rig.odoo.calls) == 7                             # no clock advance: each step retried at once
    assert rig.up.nodes_view()["announce"]["state"] == "error"

    assert await rig.step() == ANNOUNCE_CHECK_S                 # digest was NOT recorded: full list again
    assert len(rig.odoo.calls) == 8 and rig.odoo.sizes()[-1] == 3
    assert rig.up.nodes_view()["announce"] == {"state": "ok", "error": "",
                                               "last_ok_ts": rig.clock()}


async def test_rate_limit_waits_at_least_the_floor_or_retry_after(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    rig.odoo.script.extend([HTTP(429), HTTP(503, headers={"Retry-After": "900"})])

    assert await rig.step() == RATE_LIMIT_FLOOR_S
    assert await rig.step() == 900.0


async def test_failure_after_success_restarts_the_backoff_at_10(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    rig.odoo.script.extend([HTTP(503), HTTP(503)])
    assert [await rig.step(), await rig.step()] == [10.0, 20.0]
    await rig.step()                                            # ok
    rig.clock.advance(ANNOUNCE_RESEND_S)
    rig.odoo.script.append(HTTP(503))

    assert await rig.step() == 10.0


async def test_failure_on_chunk_2_of_6_keeps_chunk_1_answers_and_resends_all(make_acm):
    rig = make_acm()
    await rig.start()
    serials = observe_many(rig.nodes, 120)
    first = {s: "created" for s in serials[:20]}
    first[serials[100]] = "refused"                             # a serial of chunk 6 in chunk 1's answer
    rig.odoo.script.extend([Odoo.answers(first), HTTP(503)])

    delay = await rig.step()

    assert delay == 10.0 and rig.odoo.sizes() == [20, 20]
    answers = {i["serial"]: i["answer"] for i in rig.up.nodes_view()["items"]}
    assert [answers[s] for s in serials[:20]] == ["created"] * 20
    assert [answers[s] for s in serials[20:]] == [""] * 100     # incl. the foreign one: ignored

    assert await rig.step() == ANNOUNCE_CHECK_S                 # digest not recorded -> the whole list
    assert rig.odoo.sizes() == [20, 20] + [20] * 6
    assert {i["answer"] for i in rig.up.nodes_view()["items"]} == {"created"}


async def test_http_404_means_unsupported_and_no_call_is_ever_made_again(make_acm, caplog):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 2)
    rig.odoo.script.append(HTTP(404))

    assert await rig.step() == ANNOUNCE_STOPPED_S == 3600.0
    view = rig.up.nodes_view()["announce"]
    assert view["state"] == "unsupported" and view["error"] == "http 404"

    for _ in range(3):
        rig.clock.advance(100000)
        observe_many(rig.nodes, 1, prefix="X")
        assert await rig.step() == ANNOUNCE_STOPPED_S
    assert len(rig.odoo.calls) == 1
    assert rig.up.nodes_view()["announce"]["state"] == "unsupported"
    assert len([r for r in caplog.records if "404" in r.getMessage()
                and r.levelno == logging.WARNING and r.name == "edge.acm_uplink"]) >= 1


@pytest.mark.parametrize("reply", [REFUSE("not active"), REFUSE("unknown"),
                                   REFUSE("invalid node list")])
@pytest.mark.parametrize("mode,expected", [("lo", 270.0), ("hi", 330.0)])
async def test_refused_or_unknown_polls_slowly_with_jitter_never_in_a_tight_loop(
        make_acm, reply, mode, expected):
    rig = make_acm(rand=mode)
    await rig.start()
    observe_many(rig.nodes, 1)
    rig.odoo.script.append(reply)

    assert await rig.step() == pytest.approx(expected)
    assert set(rig.rand.calls) == {(0.9, 1.1)}


async def test_unrecognised_failure_backs_off_60_to_600(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    rig.odoo.script.extend([GARBAGE] * 6)

    assert [await rig.step() for _ in range(6)] == [60.0, 120.0, 240.0, 480.0, 600.0, 600.0]


async def test_config_error_rechecks_in_30_seconds(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    settings.acm_url = ""

    assert await rig.step() == CONFIG_RECHECK_S
    assert rig.odoo.calls == []


@pytest.mark.parametrize("result", [{"ok": True}, {"ok": True, "result": "x"},
                                    {"ok": True, "result": ["S"]}, {"ok": True, "result": None}])
async def test_answer_without_a_result_dict_is_the_failed_path(make_acm, result):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    rig.odoo.script.append(R(result))

    delay = await rig.step()

    assert delay == 60.0
    assert rig.up.nodes_view()["announce"]["error"] == "bad nodes answer"
    assert rig.up.nodes_view()["announce"]["state"] == "error"
    await rig.step()                                            # digest not recorded: sent again at once
    assert len(rig.odoo.calls) == 2


async def test_answers_are_stored_shown_sanitised_and_unknown_serials_ignored(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 7, prefix="S")
    rig.odoo.script.append(Odoo.answers({
        "S0000": "created", "S0001": "updated", "S0002": "claim", "S0003": "refused",
        "S0004": "invalid", "S0005": "weird", "S0006": 5, "ZZ": "created"}))

    await rig.step()

    view = rig.up.nodes_view()
    assert {i["serial"]: i["answer"] for i in view["items"]} == {
        "S0000": "created", "S0001": "updated", "S0002": "claim", "S0003": "refused",
        "S0004": "invalid", "S0005": "unknown", "S0006": ""}
    assert view["total"] == 7                                   # "ZZ" did not become a node


async def test_refused_and_claim_warn_once_per_change_not_per_cycle(make_acm, caplog):
    rig = make_acm()
    await rig.start()
    rig.nodes.observe("S1", "a")
    cycles = ["refused", "refused", "claim", "claim", "updated", "created", "refused"]
    expected_warnings = [1, 1, 2, 2, 2, 2, 3]

    for answer, expected in zip(cycles, expected_warnings):
        rig.odoo.script.append(Odoo.answers({"S1": answer}))
        rig.clock.advance(ANNOUNCE_RESEND_S)
        await rig.step()
        assert len([r for r in node_warnings(caplog) if "S1" in r.getMessage()]) == expected, answer


async def test_stored_answers_survive_a_reopened_store(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 3, prefix="S")
    rig.odoo.script.append(Odoo.answers(
        {"S0000": "created", "S0001": "claim", "S0002": "refused"}))
    await rig.step()
    before = {i["serial"]: i["answer"] for i in rig.nodes.view()["items"]}

    reopened = AcmNodes(Store(rig.path), clock=rig.clock)

    assert {i["serial"]: i["answer"] for i in reopened.view()["items"]} == before
    assert before == {"S0000": "created", "S0001": "claim", "S0002": "refused"}


async def test_the_real_announce_loop_sends_once_active(make_acm, monkeypatch):
    monkeypatch.setattr(AcmUplink, "_announce_loop", REAL_ANNOUNCE_LOOP)
    rig = make_acm()
    observe_many(rig.nodes, 3)
    await rig.start()

    for _ in range(100):
        if rig.odoo.calls:
            break
        await asyncio.sleep(0.01)

    assert len(rig.odoo.calls) == 1 and rig.odoo.sizes() == [3]


# ======================================================================
# 8. EdgeAgent._on_value hook
# ======================================================================
async def test_hook_registers_the_node_and_channel_and_still_writes_history(
        tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        agent._on_value("N1", "Temp C", 1.5, "ok", 0, 1_800_000_000.0, True)

        view = agent.acm.nodes.view()
        assert (view["total"], view["channels"]) == (1, 1)
        assert mapping(agent.acm.nodes, "N1") == {"Temp C": "temp_c"}
        assert agent.store.history_latest("N1", "Temp C")["v"] == 1.5
        assert agent._pending == {}                             # profile acm: no pcm batch
    finally:
        await agent.odoo.aclose()


async def test_hook_exception_is_logged_once_and_does_not_break_history(
        tmp_path, monkeypatch, caplog):
    agent, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        def boom(serial, ch):
            raise RuntimeError("boom")

        monkeypatch.setattr(agent.acm.nodes, "observe", boom)
        for i in range(5):
            agent._on_value("N1", "t", float(i), "ok", 0, 1_800_000_000.0 + i, True)

        errors = [r for r in caplog.records if r.levelno >= logging.ERROR
                  and "lỗi ghi nhận node" in r.getMessage()]
        assert len(errors) == 1
        assert agent.store.history_latest("N1", "t")["v"] == 4.0
    finally:
        await agent.odoo.aclose()


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_other_profiles_create_no_virtual_nodes(tmp_path, monkeypatch, profile):
    agent, _, _ = _make_agent(tmp_path, profile, monkeypatch)
    try:
        assert agent.acm is None
        agent._on_value("N1", "t", 1.0, "ok", 0, 1_800_000_000.0, True)

        assert agent.store.acm_nodes_load() == ([], [])
        assert agent.store.history_latest("N1", "t")["v"] == 1.0
    finally:
        await agent.odoo.aclose()


# ======================================================================
# 9. thread safety
# ======================================================================
def test_concurrent_observe_is_consistent_and_flush_persists_exactly_the_memory(env):
    settings.acm_max_nodes = 1000
    raws = ["A-b", "a_b", "a.b", "A b", "t%d" % 1, "T 1", "x", "y"]
    serials = ["S%03d" % i for i in range(60)]
    errors = []
    barrier = threading.Barrier(8)

    def worker(seed):
        rng = random.Random(seed)
        try:
            barrier.wait()
            for _ in range(15):
                order = [(s, r) for s in serials for r in raws]
                rng.shuffle(order)
                for serial, raw in order:
                    env.nodes.observe(serial, raw)
        except Exception as e:                                  # noqa: BLE001
            errors.append(e)

    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    finally:
        sys.setswitchinterval(previous)

    assert errors == []
    view = env.nodes.view()
    assert view["total"] == 60 and view["channels"] == 60 * len(raws)
    assert (env.nodes.invalid, env.nodes.dropped_nodes, env.nodes.dropped_channels) == (0, 0, 0)
    memory = {}
    for serial in serials:
        codes = mapping(env.nodes, serial)
        assert set(codes) == set(raws) and len(set(codes.values())) == len(raws)
        assert all(odoo_key(c) for c in codes.values())
        memory[serial] = codes
    assert env.nodes.flush()
    nodes, chmap = Store(env.path).acm_nodes_load()
    on_disk = {}
    for serial, raw, code in chmap:
        on_disk.setdefault(serial, {})[raw] = code
    assert on_disk == memory and len(nodes) == 60


# ======================================================================
# 10. stop()
# ======================================================================
async def test_stop_leaves_no_error_records_with_both_loops_running(make_acm, monkeypatch, caplog):
    monkeypatch.setattr(AcmUplink, "_announce_loop", REAL_ANNOUNCE_LOOP)
    monkeypatch.setattr(AcmUplink, "_enrol_loop", REAL_LOOP)
    rig = make_acm()
    observe_many(rig.nodes, 2)
    await rig.start(enrol=False)                                # the real enrol loop registers by itself
    for _ in range(100):
        if rig.odoo.calls:
            break
        await asyncio.sleep(0.01)
    assert rig.odoo.calls, "the announce loop never sent"
    caplog.clear()

    await rig.up.stop()

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert rig.up._task is None and rig.up._nodes_task is None


async def test_stop_flushes_pending_discoveries(make_acm):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 2, channels=("a", "b"))
    assert Store(rig.path).acm_nodes_load() == ([], [])

    await rig.up.stop()

    nodes, chmap = Store(rig.path).acm_nodes_load()
    assert sorted(n[0] for n in nodes) == ["N0000", "N0001"] and len(chmap) == 4


async def test_stop_without_start_still_flushes(make_acm):
    rig = make_acm()
    observe_many(rig.nodes, 1)

    await rig.up.stop()

    assert [n[0] for n in Store(rig.path).acm_nodes_load()[0]] == ["N0000"]


# ======================================================================
# 11. /ops
# ======================================================================
def shownodes_source():
    match = re.search(r"function showNodes\(n\) \{(.*?)\n\}\n", ops_api.PAGE, re.S)
    assert match, "showNodes not found in the /ops page"
    return match.group(1)


def test_ops_page_shownodes_renders_with_textcontent_only():
    body = shownodes_source()

    assert "textContent" in body
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(",
                   "new Function", "setAttribute", ".src", ".href", "onclick", "onerror"):
        assert banned not in body, banned
    for field in ("n.announce", "n.total", "n.channels", "n.dropped_nodes", "n.dropped_channels",
                  "n.invalid", "n.load_error", "n.items", "it.serial", "it.acm_serial",
                  "it.answer", "it.renamed", "an.state", "an.error"):
        assert field in body, field
    assert ops_api.PAGE.count("function showNodes") == 1
    assert ops_api.PAGE.count("showNodes(a.nodes)") == 1       # called from drawAcm, nowhere else
    assert 'id="acmNodes"' in ops_api.PAGE and 'id="acmNodeCards"' in ops_api.PAGE


async def test_ops_state_carries_the_nodes_view_without_secrets_and_with_caps(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    settings.acm_max_nodes = 400
    nodes = rig.up.nodes
    observe_many(nodes, 250)
    xss = "<img src=x onerror=alert(1)>"
    for i in range(12):
        nodes.observe("A-RENAMED", "Ch-%d" % i)
    nodes.observe("A-RENAMED", xss)
    nodes.observe("-bad", "a")                                  # one invalid serial
    assert nodes.prepare() is not None                          # creates every node secret
    secrets_ = list(rig.world.store.kv_get(KV_SECRETS).values())
    assert len(secrets_) == 251

    resp = rig.client.get("/ops/api/state")
    page = rig.client.get("/ops").text
    body = resp.json()["acm"]["nodes"]

    assert set(body) == {"total", "channels", "dropped_nodes", "dropped_channels", "invalid",
                         "overflow", "load_error", "prefix", "prefix_frozen", "items",
                         "announce", "auto_approve"}      # auto_approve: step 15b (`_down`)
    assert (body["prefix"], body["prefix_frozen"]) == ("", True)   # prepare() above froze it
    assert set(body["announce"]) == {"state", "error", "last_ok_ts"}
    assert body["announce"]["state"] == "waiting"               # pending edge: not announcing
    assert (body["total"], body["invalid"], body["load_error"]) == (251, 1, False)
    assert body["channels"] == 250 + 13
    assert len(body["items"]) == 200                            # capped
    renamed = next(i for i in body["items"] if i["serial"] == "A-RENAMED")
    assert len(renamed["renamed"]) == 8 and renamed["channels"] == 13
    assert all(set(i) == {"serial", "acm_serial", "state", "answer", "channels", "renamed"}
               for i in body["items"])
    assert body == rig.up.nodes_view()
    for secret in secrets_:
        assert secret not in resp.text and secret not in page
    assert xss not in page                                      # raw names are data, never page source


# ======================================================================
# 12. load_error fail-closed + corrupt rows
# ======================================================================
@pytest.mark.parametrize("broken", ["acm_nodes_load", "kv_get"])
async def test_unreadable_saved_state_fails_closed_for_nodes_only(make_acm, monkeypatch, broken):
    rig = make_acm()
    def boom(*args, **kwargs):
        raise OSError("db locked")
    monkeypatch.setattr(rig.store, broken, boom)
    nodes = AcmNodes(rig.store, clock=rig.clock)

    assert nodes.load_error is True
    nodes.observe("N1", "a")
    assert nodes.view()["total"] == 0 and nodes.view()["load_error"] is True
    assert nodes.invalid == 0 and nodes.prepare() is None and nodes.flush() is True

    monkeypatch.undo()
    rig.up.nodes = nodes                                         # the uplink running with that AcmNodes
    await rig.start()
    nodes.observe("N1", "a")
    assert await rig.step() == LOOP_ERROR_SLEEP_S
    assert rig.odoo.calls == []
    assert rig.up.nodes_view()["load_error"] is True
    assert Store(rig.path).acm_nodes_load() == ([], [])


async def test_load_error_does_not_touch_history_or_the_measurement_path(tmp_path, monkeypatch):
    def boom(self):
        raise OSError("db locked")
    monkeypatch.setattr(Store, "acm_nodes_load", boom)
    agent, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        assert agent.acm.nodes.load_error is True
        agent._on_value("N1", "t", 2.5, "ok", 0, 1_800_000_000.0, True)

        assert agent.store.history_latest("N1", "t")["v"] == 2.5
        assert agent.acm.nodes.view()["total"] == 0
    finally:
        await agent.odoo.aclose()


def test_corrupt_rows_are_skipped_on_load_without_crashing(env):
    env.store.kv_set(KV_PREFIX, {"prefix": ""})        # a valid frozen prefix: rows carry acm_serial
    cx = env.store._cx
    cx.executemany(
        "INSERT INTO acm_nodes(serial, acm_serial, state, answer, answer_ts, first_seen) "
        "VALUES(?,?,?,?,?,?)", [
            ("OK1", "", "pending", "", 0, 1.0),
            (b"blob", "", "pending", "", 0, 1.0),                 # non-str serial
            ("bad serial", "", "pending", "", 0, 1.0),            # fails SERIAL_RE
            ("OK2", "bad acm serial!", "pending", "created", 1, 1.0),
            ("OK3", "OK3", "pending", "weirdanswer", 0, 5.0),
            ("OK4", "OK4", "", "claim", 0, "not-a-number"),
        ])
    cx.executemany("INSERT INTO acm_chmap(serial, edge_ch, acm_ch) VALUES(?,?,?)", [
        ("OK1", "Raw A", "a"), ("OK1", "BadAcm", "Bad Acm"), ("OK1", b"blob", "x"),
        ("OK1", "Zed", 5), ("bad serial", "c", "c"), ("GHOST", "g", "g")])
    cx.commit()

    nodes = env.reopen()

    assert nodes.load_error is False
    items = {i["serial"]: i for i in nodes.view()["items"]}
    assert set(items) == {"OK1", "OK2", "OK3", "OK4", "GHOST"}
    assert items["OK1"]["channels"] == 1 and items["GHOST"]["channels"] == 1
    assert items["OK2"]["acm_serial"] == ""                      # unusable acm serial dropped
    assert items["OK3"]["answer"] == "" and items["OK4"]["answer"] == "claim"
    assert items["OK4"]["state"] == "pending"
    announce = nodes.prepare()                                   # still announce-able, conformant
    assert announce is not None and len(announce.entries) == 5
    for entry in announce.entries:
        assert_entry(entry)


# ======================================================================
# 13. round-1 review fixes (M1 lazy prefix freeze / fail-closed load / duplicate serial,
#     M2 flush after build, M3 corrupt secret entry, M4 channel before node, M6 loop traceback,
#     M7 announce cache, M8 problem nodes first). Regression guards: each is named after its change.
# ======================================================================
GOOD_SECRET = "ab" * 32


def fail_closed(nodes, caplog):
    """The state AcmNodes must be in after a load error: nothing observed, nothing announced."""
    assert nodes.load_error is True and nodes.view()["load_error"] is True
    assert [r for r in caplog.records if r.name == NODES_LOGGER and r.levelno == logging.ERROR]
    before = nodes.view()["total"]                             # rows loaded from disk stay visible
    nodes.observe("N9", "a")
    assert nodes.view()["total"] == before and nodes.invalid == 0
    assert "N9" not in {i["serial"] for i in nodes.view()["items"]}
    assert nodes.prepare() is None


# ---- M1: the prefix is frozen LAZILY ---------------------------------------------------------
def test_prepare_with_zero_nodes_freezes_nothing_and_writes_no_prefix_kv(env):
    for _ in range(3):
        assert env.nodes.prepare() == Announce([], [], "")
    assert env.store.kv_get(KV_PREFIX) is None
    view = env.nodes.view()
    assert (view["prefix"], view["prefix_frozen"]) == ("", False)

    settings.acm_serial_prefix = "LATE-"                       # operator sets it before the first node
    assert (env.nodes.view()["prefix"], env.nodes.view()["prefix_frozen"]) == ("LATE-", False)
    assert env.reopen().prepare() == Announce([], [], "")      # also after a restart: still unfrozen
    assert env.store.kv_get(KV_PREFIX) is None

    env.nodes.observe("N1", "a")
    assert [e["serial"] for e in env.nodes.prepare().entries] == ["LATE-N1"]
    assert env.store.kv_get(KV_PREFIX) == {"prefix": "LATE-"}
    assert (env.nodes.view()["prefix"], env.nodes.view()["prefix_frozen"]) == ("LATE-", True)


async def test_an_active_edge_with_no_node_keeps_the_prefix_settable_until_the_first_node(
        make_acm, caplog):
    rig = make_acm()
    await rig.start()
    for _ in range(4):                                         # ACTIVE, several announce cycles
        assert await rig.step() == ANNOUNCE_CHECK_S
    assert rig.up.nodes_view()["announce"]["state"] == "idle"
    assert rig.store.kv_get(KV_PREFIX) is None and rig.odoo.calls == []

    settings.acm_serial_prefix = "LATE-"
    rig.nodes.observe("N1", "a")
    await rig.step()
    assert rig.odoo.calls[0][1]["serials"] == ["LATE-N1"]
    assert rig.store.kv_get(KV_PREFIX) == {"prefix": "LATE-"}

    settings.acm_serial_prefix = "OTHER-"                      # frozen once a node was assigned
    rig.nodes.observe("N2", "a")
    for _ in range(3):
        await rig.step()
    assert rig.odoo.calls[-1][1]["serials"] == ["LATE-N1", "LATE-N2"]
    view = rig.nodes.view()
    assert (view["prefix"], view["prefix_frozen"]) == ("LATE-", True)
    assert rig.store.kv_get(KV_PREFIX) == {"prefix": "LATE-"}
    assert len([r for r in node_warnings(caplog) if "EDGE_ACM_SERIAL_PREFIX" in r.getMessage()]) == 1


# ---- M1: load_error (fail-closed) cases ----------------------------------------------------------
@pytest.mark.parametrize("stored", ["-bad", "a b", "P" * 17, "é", "x\n"])
def test_an_invalid_stored_prefix_is_a_load_error(env, caplog, stored):
    env.store.kv_set(KV_PREFIX, {"prefix": stored})

    fail_closed(env.reopen(), caplog)


def test_a_stored_acm_serial_without_the_prefix_kv_is_a_load_error(env, caplog):
    env.store.acm_nodes_save([("N1", "N1", "pending", "created", 1.0, 1.0)], [("N1", "a", "a")])

    fail_closed(env.reopen(), caplog)
    assert env.store.kv_get(KV_PREFIX) is None                  # nothing was repaired silently


def test_a_stored_acm_serial_with_a_valid_prefix_kv_is_not_a_load_error(env):
    env.store.acm_nodes_save([("N1", "P-N1", "pending", "created", 1.0, 1.0)], [("N1", "a", "a")])
    env.store.kv_set(KV_PREFIX, {"prefix": "P-"})

    nodes = env.reopen()

    assert nodes.load_error is False
    assert [e["serial"] for e in nodes.prepare().entries] == ["P-N1"]


@pytest.mark.parametrize("stored", [{"prefix": 5}, "garbage", ["x"], {}, {"prefix": None}])
def test_an_unusable_prefix_kv_without_assigned_nodes_just_stays_unfrozen(env, stored):
    env.store.kv_set(KV_PREFIX, stored)
    env.store.acm_nodes_save([("N1", "", "pending", "", 0.0, 1.0)], [("N1", "a", "a")])

    nodes = env.reopen()

    assert nodes.load_error is False and nodes.view()["prefix_frozen"] is False
    assert [e["serial"] for e in nodes.prepare().entries] == ["N1"]
    assert env.store.kv_get(KV_PREFIX) == {"prefix": ""}


def test_a_candidate_acm_serial_equal_to_another_nodes_is_not_assigned(env, caplog):
    # a hand-edited / corrupt row: node N1 already owns the Odoo serial "N2"
    env.store.kv_set(KV_PREFIX, {"prefix": ""})
    env.store.acm_nodes_save([("N1", "N2", "pending", "created", 1.0, 1.0)], [("N1", "a", "a")])
    nodes = env.reopen()
    nodes.observe("N2", "a")                                    # its candidate is "N2": taken

    for _ in range(3):
        announce = nodes.prepare()

    assert announce.serials == ["N2"] and [e["meta"]["name"] for e in announce.entries] == ["N1"]
    items = {i["serial"]: i for i in nodes.view()["items"]}
    assert items["N2"]["answer"] == "invalid" and items["N2"]["acm_serial"] == ""
    assert items["N1"]["acm_serial"] == "N2"
    assert nodes.invalid == 1
    assert len([r for r in node_warnings(caplog) if "N2" in r.getMessage()]) == 1
    assert len(set(announce.serials)) == len(announce.serials)


# ---- M2: everything announced is on disk before prepare() returns --------------------------------
def test_a_channel_observed_while_the_announce_is_built_is_on_disk_when_prepare_returns(env,
                                                                                        monkeypatch):
    env.nodes.observe("N1", "a")
    real = env.nodes._ensure_secrets
    on_disk_at_secrets = []

    def racing(acm_serials):
        if not on_disk_at_secrets:
            on_disk_at_secrets.append(Store(env.path).acm_nodes_load()[0])
            env.nodes.observe("N1", "late")                     # another thread, mid-build
        return real(acm_serials)

    monkeypatch.setattr(env.nodes, "_ensure_secrets", racing)

    announce = env.nodes.prepare()

    assert [r[:2] for r in on_disk_at_secrets[0]] == [("N1", "N1")]   # acm_serial persisted BEFORE secrets
    assert {c["label"] for c in announce.entries[0]["meta"]["channels"]} == {"a", "late"}
    _, chmap = Store(env.path).acm_nodes_load()                 # what a crash right now would keep
    assert {row[1] for row in chmap} == {"a", "late"}


def test_prepare_returns_none_when_the_final_flush_fails_and_recovers_afterwards(env, monkeypatch):
    env.nodes.observe("N1", "a")
    real_node, real_save = env.nodes._ensure_secrets, env.store.acm_nodes_save
    fired = []

    def racing(acm_serials):
        if not fired:
            fired.append(1)
            env.nodes.observe("N1", "late")
        return real_node(acm_serials)

    def refuse_late(nodes, chmap):
        if any(row[1] == "late" for row in chmap):
            raise OSError("disk full")
        real_save(nodes, chmap)

    monkeypatch.setattr(env.nodes, "_ensure_secrets", racing)
    monkeypatch.setattr(env.store, "acm_nodes_save", refuse_late)

    assert env.nodes.prepare() is None                          # not announced: "late" is not durable

    monkeypatch.setattr(env.store, "acm_nodes_save", real_save)
    announce = env.nodes.prepare()
    assert {c["label"] for c in announce.entries[0]["meta"]["channels"]} == {"a", "late"}
    assert {row[1] for row in Store(env.path).acm_nodes_load()[1]} == {"a", "late"}


# ---- M3: a malformed secrets entry fails closed, never regenerates -------------------------------
@pytest.mark.parametrize("stored", [
    {"N1": "a" * 63}, {"N1": "A" * 64}, {"N1": 5}, {"N1": "g" * 64}, {"N1": "a" * 65},
    {"N1": None}, {"N1": GOOD_SECRET, "OLD": "short"}, {"OTHER": GOOD_SECRET, "N1": ["x"]},
])
def test_any_malformed_secret_entry_fails_closed_without_regenerating(env, caplog, stored):
    env.nodes.observe("N1", "a")
    env.store.kv_set(KV_SECRETS, stored)
    written = []
    real = env.store.kv_set
    env.store.kv_set = lambda key, value: (written.append(key), real(key, value))[1]

    for _ in range(2):
        assert env.nodes.prepare() is None

    assert KV_SECRETS not in written
    assert env.store.kv_get(KV_SECRETS) == stored               # untouched, good entries included
    errors = [r.getMessage() for r in caplog.records
              if r.name == NODES_LOGGER and r.levelno == logging.ERROR]
    assert errors and all(KV_SECRETS in m for m in errors)


def test_a_non_string_secret_key_fails_closed_too(env, caplog, monkeypatch):
    env.nodes.observe("N1", "a")
    real_get, real_set = env.store.kv_get, env.store.kv_set
    written = []
    monkeypatch.setattr(env.store, "kv_get", lambda key, default=None: (
        {5: GOOD_SECRET} if key == KV_SECRETS else real_get(key, default)))
    monkeypatch.setattr(env.store, "kv_set", lambda key, value: (written.append(key),
                                                                 real_set(key, value))[1])

    assert env.nodes.prepare() is None

    assert KV_SECRETS not in written
    assert [r for r in caplog.records if r.name == NODES_LOGGER and r.levelno == logging.ERROR
            and KV_SECRETS in r.getMessage()]


def test_after_the_malformed_secret_is_fixed_by_hand_the_stored_secret_is_used(env):
    env.nodes.observe("N1", "a")
    env.store.kv_set(KV_SECRETS, {"N1": "a" * 63})
    assert env.nodes.prepare() is None

    env.store.kv_set(KV_SECRETS, {"N1": GOOD_SECRET})           # the operator repairs the kv

    sha = hashlib.sha256(GOOD_SECRET.encode()).hexdigest()
    assert env.nodes.prepare().entries[0]["secret_sha256"] == sha


async def test_a_malformed_secret_entry_means_no_request_in_the_announce_loop(make_acm):
    rig = make_acm()
    await rig.start()
    rig.store.kv_set(KV_SECRETS, {"N0000": "A" * 64})
    observe_many(rig.nodes, 1)

    assert await rig.step() == LOOP_ERROR_SLEEP_S
    assert rig.odoo.calls == [] and rig.up.nodes_view()["announce"]["error"] == "nodes: not ready"
    assert rig.store.kv_get(KV_SECRETS) == {"N0000": "A" * 64}


# ---- M4: the channel is validated BEFORE the node is created ------------------------------------
@pytest.mark.parametrize("bad", ["", "c" * 129, "\ud800", "ab\udc00cd"])
def test_a_node_whose_only_channel_is_invalid_is_not_created_counted_and_logged_once(
        env, caplog, bad):
    for _ in range(30):
        env.nodes.observe("N", bad)

    assert env.nodes.invalid == 1 and len(node_warnings(caplog)) == 1
    assert env.nodes.view()["total"] == 0
    assert env.nodes.flush() is True
    assert Store(env.path).acm_nodes_load() == ([], [])         # not in SQLite either
    assert env.nodes.prepare() == Announce([], [], "")          # and never announced as an empty node
    log_blob(caplog).encode("utf-8")

    env.nodes.observe("N", "good")                              # the same serial, a valid channel

    assert env.nodes.view()["total"] == 1 and env.nodes.view()["channels"] == 1
    assert env.nodes.invalid == 1
    assert env.nodes.flush() is True
    nodes, chmap = Store(env.path).acm_nodes_load()
    assert [n[0] for n in nodes] == ["N"] and [c[:2] for c in chmap] == [("N", "good")]


def test_an_invalid_channel_on_an_existing_node_keeps_the_node_and_its_channels(env):
    env.nodes.observe("N", "a")
    for bad in ("", "c" * 129, "\ud800"):
        env.nodes.observe("N", bad)

    assert env.nodes.invalid == 3
    assert env.nodes.view()["total"] == 1 and set(mapping(env.nodes, "N")) == {"a"}


def test_the_channel_cap_still_applies_to_existing_nodes_and_not_to_a_new_nodes_first_channel(env):
    settings.acm_max_channels = 0                               # clamped to 1
    env.nodes.observe("N", "c1")                                # a NEW node: its first channel is kept
    env.nodes.observe("N", "c2")
    env.nodes.observe("N", "")                                  # invalid wins over the cap check

    assert env.nodes.view()["channels"] == 1
    assert (env.nodes.dropped_channels, env.nodes.invalid) == (1, 1)


# ---- M6: an unexpected exception in the announce loop -------------------------------------------
async def test_announce_loop_logs_one_traceback_per_exception_class_and_keeps_running(
        make_acm, monkeypatch, caplog):
    rig = make_acm()
    await rig.start()
    observe_many(rig.nodes, 1)
    classes = [ValueError, ValueError, KeyError, ValueError, KeyError, RuntimeError] * 3
    queue = deque(classes)
    real_prepare = rig.nodes.prepare

    def flaky():
        if queue:
            raise queue.popleft()("boom")
        return real_prepare()

    monkeypatch.setattr(rig.nodes, "prepare", flaky)
    naps, states = [], []

    async def nap(delay):
        naps.append(delay)
        states.append(rig.up.nodes_view()["announce"]["error"])
        await asyncio.sleep(0)
        if len(naps) == len(classes) + 1:
            rig.up._stopping.set()

    monkeypatch.setattr(rig.up, "_nap", nap)

    await asyncio.wait_for(REAL_ANNOUNCE_LOOP(rig.up), 10)

    errors = [r for r in caplog.records if r.name == "edge.acm_uplink"
              and r.levelno == logging.ERROR and "vòng announce node" in r.getMessage()]
    assert sorted(r.exc_info[0].__name__ for r in errors) == ["KeyError", "RuntimeError",
                                                              "ValueError"]
    assert all("Traceback" in logging.Formatter().formatException(r.exc_info) for r in errors)
    assert naps == [LOOP_ERROR_SLEEP_S] * len(classes) + [ANNOUNCE_CHECK_S]
    assert states == ["internal: %s" % c.__name__ for c in classes] + [""]
    assert len(rig.odoo.calls) == 1                             # the loop recovered and announced
    assert rig.up.nodes_view()["announce"]["state"] == "ok"


# ---- M7: the announce cache ----------------------------------------------------------------------
def test_prepare_returns_the_same_announce_until_node_channel_or_serial_changes(env, monkeypatch):
    builds = []
    real = env.nodes._ensure_secrets
    monkeypatch.setattr(env.nodes, "_ensure_secrets",
                        lambda serials: (builds.append(list(serials)), real(serials))[1])
    env.nodes.observe("N1", "a")
    first = env.nodes.prepare()
    assert len(builds) == 1

    env.clock.advance(1000)
    env.nodes.observe("N1", "a")                                # a plain reading
    assert env.nodes.prepare() is first and len(builds) == 1    # same object, nothing rebuilt
    assert env.nodes.prepare() is first and len(builds) == 1

    env.nodes.observe("N1", "b")                                # a new channel: the cache is stale
    second = env.nodes.prepare()
    assert second is not first and len(builds) == 2
    assert {c["label"] for c in second.entries[0]["meta"]["channels"]} == {"a", "b"}
    assert set(second.entries[0]["seen"]) == {"a", "b"} and second.digest != first.digest
    assert env.nodes.prepare() is second and len(builds) == 2

    env.nodes.observe("N2", "a")                                # a new node
    third = env.nodes.prepare()
    assert third is not second and third.serials == ["N1", "N2"] and len(builds) == 3
    assert third.digest not in (first.digest, second.digest)

    env.nodes.record_answers({"N1": "refused"})                 # an answer is not part of the entries
    assert env.nodes.prepare() is third and len(builds) == 3

    reopened = env.reopen()                                     # a restart: no cache, same content
    rebuilt = reopened.prepare()
    assert rebuilt is not third and rebuilt.entries == third.entries
    assert rebuilt.digest == third.digest


def test_the_cache_follows_the_serial_assignment_of_nodes_seen_after_a_cached_prepare(env):
    env.nodes.observe("N1", "a")
    first = env.nodes.prepare()
    env.nodes.observe("N2", "x")                                # seen, not yet assigned an acm_serial

    second = env.nodes.prepare()                                # assignment + new entry in one call

    assert second is not first and [e["serial"] for e in second.entries] == ["N1", "N2"]
    assert {r[0]: r[1] for r in Store(env.path).acm_nodes_load()[0]} == {"N1": "N1", "N2": "N2"}


# ---- M8: nodes with a problem answer are listed first --------------------------------------------
def test_view_lists_problem_nodes_first_so_the_200_item_cap_never_hides_them(env):
    settings.acm_max_nodes = 400
    serials = observe_many(env.nodes, 250)
    assert env.nodes.prepare() is not None
    env.nodes.record_answers({"N0249": "refused", "N0248": "claim", "N0247": "invalid",
                              "N0246": "weird", "N0245": "created", "N0000": "updated"})

    view = env.nodes.view()
    items = view["items"]

    assert view["total"] == 250 and len(items) == VIEW_NODES_MAX == 200
    assert [(i["serial"], i["answer"]) for i in items[:4]] == [
        ("N0246", "unknown"), ("N0247", "invalid"), ("N0248", "claim"), ("N0249", "refused")]
    assert [i["serial"] for i in items[4:]] == serials[:196]    # the rest: by serial, N0245 cut
