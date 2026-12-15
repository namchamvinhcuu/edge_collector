# -*- coding: utf-8 -*-
"""Tests for the hub `_down` handler of profile acm (plan acm-edge-upgrade, step 15b):
`AcmDown` (edge_collector/acm_down.py), `AcmNodes.apply_decision/revoke/command_target`,
`AcmConfigWatcher.remote_write_source`, the oversize `_down` log of `AcmHub` and the wiring
(`HubLink._on_down`, `AcmUplink.attach(down=)`/`stop()`, `EdgeAgent`).

`cmd` WRITES TO REAL DEVICES, so most cases drive the REAL chain end to end: a real temp `Store`,
real `AcmNodes`, a real `SourceManager` + `AcmConfigWatcher` fed by a sources file with `sim`
sources. Only the `sim` driver kind is ever started; its `command` is replaced by a recorder
(`rig.calls`), so no write can leave the process. Pure cases use small fakes.

Hub contract (read-only reference, Odoo dksk pcm_core/pcm_node_enroll.py:90-95 and
pcm_mqtt/pcm_edge.py:98-115): `{"type":"claim_decision","serial","status","secret_sha256"}`,
`{"type":"node_revoke","serial"}`, `{"type":"auto_approve","on"}`, `{"type":"cmd","serial",
"channel","value"}` with NO id/ts/ack. `serial`/`channel` are the ODOO names (prefix applied,
channel sanitised); the edge maps them back. The sources file uses the raw channel `Relay-1.A`,
which the sanitiser renames to `relay_1_a`, so the reverse mapping is really exercised.

Nothing here opens a socket (tests/conftest.py guard), touches the real .env or any non-sim driver."""
import asyncio
import ast
import hashlib
import inspect
import json
import logging
import os
import subprocess
import sys
import types
from pathlib import Path

import httpx
import pytest

import edge_collector
import edge_collector.acm_down as acm_down
import edge_collector.acm_hub as acm_hub
from edge_collector.acm_client import AcmClient
from edge_collector.acm_config import AcmConfigWatcher, parse_sources
from edge_collector.acm_down import (
    CMD_MAX_PENDING, CMD_MAX_WAIT_S, ID_MAX, SUPPRESS_KEYS_MAX, VALUE_STR_MAX, AcmDown)
from edge_collector.acm_hub import DOWN_MAX_BYTES, DOWN_WARN_EVERY_S, AcmHub
from edge_collector.acm_hub_link import HubLink
from edge_collector.acm_nodes import KV_SECRETS, AcmNodes
from edge_collector.acm_uplink import AcmUplink
from edge_collector.config import settings
from edge_collector.drivers.sim import SimDriver
from edge_collector.manager import SourceManager
from edge_collector.store import Store

from test_acm_hub_conn import FakeClient, hubs, log_text, wait_for  # noqa: F401  (hubs = fixture)
from test_acm_hub_link import CODE, URL, URL2, Rig as LinkRig, StubNodes
from test_smt_uplink import _make_agent

pytestmark = pytest.mark.anyio

SERIAL = "PLC-1"                    # edge serial (the sources file `serial`)
RAW = "Relay-1.A"                   # raw channel name; the sanitiser makes it `relay_1_a`
RAW2 = "Relay-2"                    # -> `relay_2`
PREFIX = "ACM-"
ODOO_SERIAL = PREFIX + SERIAL
ODOO_CH = "relay_1_a"
ODOO_CH2 = "relay_2"
DOWN_LOGGER = "edge.acm.down"
KEY = "K3Y-s3cret-" + "a1b2c3d4" * 8


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _debug_logs(caplog):
    caplog.set_level(logging.DEBUG)


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


# ----------------------------------------------------------------------
# builders
# ----------------------------------------------------------------------
def sim_src(code="plc1", serial=SERIAL, channels=(RAW, RAW2, "Temp"), remote=(RAW, RAW2)):
    out = {"code": code, "kind": "sim", "serial": serial, "poll_ms": 60000,
           "channels": [{"code": c, "kind": "measure"} for c in channels]}
    if remote is not None:
        out["remote_write_channels"] = list(remote)
    return out


def cmd_msg(serial=ODOO_SERIAL, channel=ODOO_CH, value=1, **extra):
    msg = {"type": "cmd", "serial": serial, "channel": channel, "value": value}
    msg.update(extra)
    return msg


def raw_cmd(value_json, serial=ODOO_SERIAL, channel=ODOO_CH):
    """A `cmd` whose value is spliced in as JSON TEXT (NaN / Infinity / 1e999 are not dumpable)."""
    return ('{"type":"cmd","serial":"%s","channel":"%s","value":%s}'
            % (serial, channel, value_json)).encode()


def audits(caplog):
    """The one-line-per-attempt audit records: `acm cmd: serial=.. channel=.. value=.. -> outcome`."""
    return [r.getMessage() for r in caplog.records
            if r.name == DOWN_LOGGER and r.getMessage().startswith("acm cmd: serial=")
            and " -> " in r.getMessage()]


def results(caplog):
    return [r.getMessage() for r in caplog.records
            if r.name == DOWN_LOGGER and r.getMessage().startswith("acm cmd: serial=")
            and " result " in r.getMessage()]


def down_records(caplog, level=None):
    return [r for r in caplog.records if r.name == DOWN_LOGGER
            and (level is None or r.levelno == level)]


class Rig:
    """Real Store + AcmNodes + SourceManager (sim sources) + AcmConfigWatcher + AcmDown."""

    def __init__(self, root, monkeypatch, *, sources=None, clock=None, commands=True,
                 suppress_s=0.0, observe=True):
        root.mkdir(parents=True, exist_ok=True)
        self.root = root
        self.dbpath = root / "n.db"
        self.srcpath = root / "acm_sources.json"
        self.clock = clock or Clock()
        self.sources = sources if sources is not None else [sim_src()]
        self.observe = observe
        self.calls = []            # (channel, cmd, value) of every SimDriver.command
        self.events = []           # ("start"|"end", value)
        self.callers = []          # the driver objects that were written to
        self.gate = None           # asyncio.Event: a write blocks inside the driver until it is set
        self.raises = None         # exception the driver raises
        monkeypatch.setattr(settings, "state_dir", root)
        monkeypatch.setattr(settings, "acm_serial_prefix", PREFIX)
        monkeypatch.setattr(settings, "acm_commands", commands)
        monkeypatch.setattr(settings, "acm_cmd_suppress_s", suppress_s)
        rig = self

        async def spy(driver, channel_code, cmd, value=None):
            rig.events.append(("start", value))
            rig.calls.append((channel_code, cmd, value))
            rig.callers.append(driver)
            if rig.gate is not None:
                await rig.gate.wait()
            if rig.raises is not None:
                raise rig.raises
            rig.events.append(("end", value))
            return {"ok": True, "status": "ok"}

        monkeypatch.setattr(SimDriver, "command", spy)
        self.store = Store(self.dbpath)
        self.nodes = AcmNodes(self.store)
        self.manager = SourceManager(lambda *a, **k: None)
        self.watcher = AcmConfigWatcher(self.manager, path_fn=lambda: self.srcpath)
        self.down = None

    async def start(self):
        self.srcpath.write_text(json.dumps({"sources": self.sources}))
        await self.watcher.poll_once(force=True)
        assert self.watcher.status()["state"] == "ok", self.watcher.status()
        if self.observe:
            for src in self.sources:
                for ch in src["channels"]:
                    self.nodes.observe(src["serial"], ch["code"])
        assert self.nodes.assign_serials()
        assert self.nodes.flush()
        self.down = AcmDown(self.nodes, self.manager, self.watcher, clock=self.clock)
        return self

    async def close(self):
        if self.down is not None:
            await self.down.stop()
        await self.manager.shutdown()

    # ---- nodes -------------------------------------------------------
    def sha(self, acm_serial=ODOO_SERIAL):
        assert self.nodes.prepare() is not None
        return hashlib.sha256(self.store.kv_get(KV_SECRETS)[acm_serial].encode("ascii")).hexdigest()

    def secret(self, acm_serial=ODOO_SERIAL):
        assert self.nodes.prepare() is not None
        return self.store.kv_get(KV_SECRETS)[acm_serial]

    def approve(self, acm_serial=ODOO_SERIAL):
        assert self.nodes.apply_decision(acm_serial, "approved", self.sha(acm_serial)) == "applied"

    def state(self, acm_serial=ODOO_SERIAL, nodes=None):
        for item in (nodes or self.nodes).view()["items"]:
            if item["acm_serial"] == acm_serial:
                return item["state"]
        return None

    # ---- driving AcmDown ---------------------------------------------
    def send(self, msg):
        self.down.handle(msg if isinstance(msg, bytes) else json.dumps(msg).encode("utf-8"))

    async def settle(self):
        for _ in range(1000):
            if not self.down._tasks:
                return
            await asyncio.sleep(0.002)
        raise AssertionError("pending cmd tasks never finished")

    async def tick(self, n=0.03):
        await asyncio.sleep(n)

    async def started(self):
        """The first (gated) write is inside the driver; then a short grace so that anything that
        WRONGLY ran concurrently has also started (negative assertions stay load-independent)."""
        for _ in range(1000):
            if self.calls:
                break
            await asyncio.sleep(0.002)
        else:
            raise AssertionError("the first write never reached the driver")
        await asyncio.sleep(0.02)

    def values(self):
        return [c[2] for c in self.calls]


@pytest.fixture
async def make_rig(tmp_path, monkeypatch):
    rigs = []

    async def build(**kw):
        rig = Rig(tmp_path / ("r%d" % len(rigs)), monkeypatch, **kw)
        rigs.append(rig)
        return await rig.start()

    yield build
    for rig in rigs:
        await rig.close()


@pytest.fixture
async def approved(make_rig):
    rig = await make_rig()
    rig.approve()
    return rig


# ======================================================================
# 1. default off
# ======================================================================
def test_the_shipped_defaults_are_commands_off_and_a_two_second_window(monkeypatch):
    settings.reload()                       # conftest already cleared every EDGE_* variable

    assert settings.acm_commands is False
    assert settings.acm_cmd_suppress_s == 2.0


def test_the_import_time_default_of_the_commands_switch_is_off():
    # `settings.reload()` above only covers the reload path; a fresh process covers the
    # class-level defaults of `Settings`. No EDGE_* variable and `dotenv` patched BEFORE
    # `edge_collector.config` is imported, so the real .env is never read.
    repo = str(Path(edge_collector.__file__).resolve().parent.parent)
    env = {k: v for k, v in os.environ.items() if not k.startswith("EDGE_")}
    code = ("import sys; sys.path.insert(0, %r);"
            "import dotenv; dotenv.load_dotenv = lambda *a, **k: False;"
            "dotenv.find_dotenv = lambda *a, **k: '';"
            "from edge_collector.config import settings;"
            "print(settings.acm_commands, settings.acm_cmd_suppress_s)" % repo)

    out = subprocess.run([sys.executable, "-I", "-c", code], env=env, capture_output=True,
                         text=True, timeout=60, cwd=repo)

    assert out.stdout.split() == ["False", "2.0"], out.stderr


async def test_a_well_formed_cmd_with_commands_off_never_reaches_a_driver(make_rig, caplog,
                                                                         monkeypatch):
    rig = await make_rig(commands=False)
    rig.approve()
    queued = []

    async def queue_command(*a, **kw):
        queued.append(a)
        return {"ok": True}

    monkeypatch.setattr(rig.manager, "queue_command", queue_command)

    rig.send(cmd_msg())
    # no task is even spawned and no suppression slot is consumed while the switch is off
    assert not rig.down._tasks and not rig.down._recent
    await rig.settle()
    await rig.tick()

    assert rig.calls == [] and queued == []
    [line] = audits(caplog)
    assert "denied" in line and "EDGE_ACM_COMMANDS=off" in line
    assert ODOO_SERIAL in line and ODOO_CH in line


async def test_the_switch_is_hot_and_is_rechecked_right_before_the_write(approved, caplog):
    rig = approved
    rig.gate = asyncio.Event()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))              # waits for the FIFO lock behind the blocked first write
    await rig.started()
    assert rig.values() == [1]
    settings.acm_commands = False           # the operator flips the switch while cmd 2 is queued
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1]
    assert [l for l in audits(caplog) if "-> denied" in l and "EDGE_ACM_COMMANDS=off" in l]
    settings.acm_commands = True
    rig.send(cmd_msg(value=3))
    await rig.settle()
    assert rig.values() == [1, 3]


# ======================================================================
# 2. the enabled path
# ======================================================================
async def test_an_approved_allow_listed_cmd_writes_once_to_the_reverse_mapped_channel(approved,
                                                                                    caplog):
    rig = approved
    assert rig.nodes.command_target(ODOO_SERIAL, ODOO_CH) == (SERIAL, RAW, "approved")

    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.calls == [(RAW, "write", 1)]          # the RAW channel, not the Odoo name
    assert rig.callers == [rig.manager.get_driver("plc1")]
    lines = audits(caplog)
    assert len(lines) == 1 and "-> accepted" in lines[0]
    [res] = results(caplog)
    assert "ok=True" in res and "status='ok'" in res


VALUE_CASES = [
    ("true", True), ("false", False), ("zero", 0), ("i64_min", -2 ** 63), ("u64_max", 2 ** 64 - 1),
    ("float", 1.5), ("neg_zero", -0.0), ("str", "on"), ("str64", "x" * VALUE_STR_MAX),
]


@pytest.mark.parametrize("value", [v for _, v in VALUE_CASES], ids=[i for i, _ in VALUE_CASES])
async def test_accepted_values_reach_the_driver_unchanged(approved, value):
    rig = approved

    rig.send(cmd_msg(value=value))
    await rig.settle()

    assert len(rig.calls) == 1
    got = rig.calls[0][2]
    assert got == value and type(got) is type(value)


async def test_the_second_allow_listed_channel_maps_back_too(approved):
    rig = approved

    rig.send(cmd_msg(channel=ODOO_CH2, value=5))
    await rig.settle()

    assert rig.calls == [(RAW2, "write", 5)]


# ======================================================================
# 3. who may write
# ======================================================================
async def test_a_channel_off_the_allow_list_is_denied(approved, caplog):
    rig = approved
    assert rig.nodes.command_target(ODOO_SERIAL, "temp") == (SERIAL, "Temp", "approved")

    rig.send(cmd_msg(channel="temp"))
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line and "remote_write_channels" in line


async def test_a_source_without_remote_write_channels_accepts_no_cmd(make_rig):
    rig = await make_rig(sources=[sim_src(remote=None)])
    rig.approve()

    rig.send(cmd_msg())
    await rig.settle()

    assert rig.calls == []


@pytest.mark.parametrize("how", ["pending", "revoked", "rejected"])
async def test_a_node_that_is_not_approved_is_denied(make_rig, caplog, how):
    rig = await make_rig()
    if how == "revoked":
        rig.approve()
        assert rig.nodes.revoke(ODOO_SERIAL) == "applied"
    elif how == "rejected":
        assert rig.nodes.apply_decision(ODOO_SERIAL, "rejected", rig.sha()) == "applied"
    assert rig.state() == how

    rig.send(cmd_msg())
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line and how in line


@pytest.mark.parametrize("over", [
    {"serial": SERIAL},                                                       # the EDGE name, not Odoo's
    {"serial": ODOO_SERIAL + "X"},
    {"serial": "ACM-NOPE"},
    {"channel": RAW},                                                         # the RAW name, not Odoo's
    {"channel": "no_such_channel"},
    {"channel": ODOO_CH.upper()},
], ids=["edge-serial", "other-serial", "unknown-serial", "raw-channel", "unknown-channel",
        "upper-channel"])
async def test_an_unknown_serial_or_channel_is_denied(approved, caplog, over):
    rig = approved

    rig.send(cmd_msg(**over))
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line and "không có trên edge này" in line


async def test_a_pushed_node_without_a_driver_source_is_denied_and_never_queued(make_rig,
                                                                                caplog,
                                                                                monkeypatch):
    rig = await make_rig()
    rig.nodes.observe("PUSH-1", "valve")                # a node/ESP32 that pushes its values
    assert rig.nodes.assign_serials() and rig.nodes.flush()
    rig.approve(PREFIX + "PUSH-1")
    rig.manager.touch_node("PUSH-1")                    # the manager knows it as a pushing node
    queued = []

    async def queue_command(*a, **kw):
        queued.append(a)
        return {"ok": True}

    monkeypatch.setattr(rig.manager, "queue_command", queue_command)
    assert "PUSH-1" in rig.manager.known_node_serials()

    rig.send(cmd_msg(serial=PREFIX + "PUSH-1", channel="valve"))
    await rig.settle()

    assert rig.calls == [] and queued == []
    [line] = audits(caplog)
    assert "denied" in line and "remote_write_channels" in line


async def test_a_pushed_channel_on_a_driver_serial_never_reaches_queue_command(approved, caplog,
                                                                              monkeypatch):
    rig = approved
    rig.nodes.observe(SERIAL, "Pushed.X")               # same serial as a DRIVER source, extra channel
    assert rig.nodes.flush()
    rig.manager.touch_node(SERIAL)
    queued = []

    async def queue_command(*a, **kw):
        queued.append(a)
        return {"ok": True}

    monkeypatch.setattr(rig.manager, "queue_command", queue_command)
    assert SERIAL in rig.manager.known_node_serials()
    assert rig.nodes.command_target(ODOO_SERIAL, "pushed_x") == (SERIAL, "Pushed.X", "approved")

    rig.send(cmd_msg(channel="pushed_x"))
    await rig.settle()

    assert rig.calls == [] and queued == []
    assert "denied" in audits(caplog)[0]


class FlipManager:
    """Authorises against the real driver, then 'loses' the channel for the dispatch lookup (what a
    config reload between the check and the dispatch would look like). `known_node_serials` says the
    serial is a known pushing node, so only `drivers_only=True` stands between the cmd and
    `queue_command`."""

    def __init__(self, manager, serial):
        self.m = manager
        self.serial = serial
        self.lookups = 0
        self.queued = []

    def driver_for_channel(self, serial, ch):
        self.lookups += 1
        return self.m.driver_for_channel(serial, ch) if self.lookups == 1 else None

    def get_driver(self, code):
        return self.m.get_driver(code)

    def known_node_serials(self):
        return [self.serial]

    async def queue_command(self, *a, **kw):
        self.queued.append((a, kw))
        return {"ok": True, "status": "ok"}


async def test_a_channel_that_vanishes_between_check_and_dispatch_is_never_queued_to_a_node(
        approved, caplog):
    rig = approved
    flip = FlipManager(rig.manager, SERIAL)
    down = AcmDown(rig.nodes, flip, rig.watcher)
    rig.down = down

    rig.send(cmd_msg())
    await rig.settle()

    assert flip.queued == []                           # drivers_only=True: never queue_command
    assert rig.calls == []
    assert any("-> accepted" in l for l in audits(caplog))
    [res] = results(caplog)
    assert "ok=False" in res and "status='error'" in res


# ======================================================================
# 4. config reload vs the write
# ======================================================================
def _swap_cfg(rig, *, route_to="plc2", keep=True):
    """A manager config where the channel is served by ANOTHER source (or by none), applied behind
    the watcher's back: the watcher's `_current` (the permission list) still says `plc1`."""
    rev1 = rig.watcher.current.source_revs["plc1"]
    sources = [{"kind": "sim", "code": "plc1", "config_rev": rev1, "serial": SERIAL},
               {"kind": "sim", "code": "plc2", "config_rev": "r2", "serial": "PLC-2"}]
    channels = [{"code": "Temp", "source": "plc1"}]
    if keep:
        channels += [{"code": RAW, "source": route_to}, {"code": RAW2, "source": route_to}]
    return {"config_version": "swapped", "sources": sources,
            "devices": [{"serial": SERIAL, "channels": channels}]}


async def test_a_channel_now_served_by_another_driver_is_denied_not_written(approved, caplog):
    rig = approved
    await rig.manager.apply_config(_swap_cfg(rig))
    other = rig.manager.driver_for_channel(SERIAL, RAW)
    assert other is not None and other is not rig.manager.get_driver("plc1")
    assert rig.watcher.remote_write_source(SERIAL, RAW) == "plc1"      # the stale permission

    rig.send(cmd_msg())
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line and "không phải driver của nguồn" in line


async def test_a_channel_removed_from_the_routes_is_denied_not_written(approved, caplog):
    rig = approved
    await rig.manager.apply_config(_swap_cfg(rig, keep=False))
    assert rig.manager.driver_for_channel(SERIAL, RAW) is None

    rig.send(cmd_msg())
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line


async def test_an_edited_sources_file_that_drops_the_permission_denies_the_next_cmd(approved):
    rig = approved
    rig.sources = [sim_src(remote=[RAW2])]
    rig.srcpath.write_text(json.dumps({"sources": rig.sources}))
    await rig.watcher.reload_now()

    rig.send(cmd_msg())
    rig.send(cmd_msg(channel=ODOO_CH2, value=9))
    await rig.settle()

    assert rig.calls == [(RAW2, "write", 9)]


# The authorisation runs AFTER the FIFO lock wait, not at receipt: a cmd queued behind a slow write
# must see the node state / permissions / routing of the moment it is written.
async def _two_cmds_one_waiting(rig):
    rig.gate = asyncio.Event()
    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))                           # waits behind the blocked first write
    await rig.started()
    assert rig.values() == [1]


async def test_a_node_revoked_while_its_cmd_waits_for_the_lock_is_denied(approved, caplog):
    rig = approved
    await _two_cmds_one_waiting(rig)

    assert rig.nodes.revoke(ODOO_SERIAL) == "applied"
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1]
    assert "-> denied" in audits(caplog)[-1] and "revoked" in audits(caplog)[-1]


async def test_a_permission_removed_while_its_cmd_waits_for_the_lock_is_denied(approved, caplog):
    rig = approved
    await _two_cmds_one_waiting(rig)

    rig.sources = [sim_src(remote=[RAW2])]
    rig.srcpath.write_text(json.dumps({"sources": rig.sources}))
    await rig.watcher.reload_now()
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1]
    assert "-> denied" in audits(caplog)[-1] and "remote_write_channels" in audits(caplog)[-1]


async def test_a_channel_re_routed_while_its_cmd_waits_for_the_lock_is_denied(approved, caplog):
    rig = approved
    await _two_cmds_one_waiting(rig)

    await rig.manager.apply_config(_swap_cfg(rig))
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1]
    assert "-> denied" in audits(caplog)[-1] and "không phải driver của nguồn" in audits(caplog)[-1]


async def test_remote_write_is_closed_while_apply_config_runs_and_reopens_after(approved, caplog,
                                                                              monkeypatch):
    rig = approved
    entered, release = asyncio.Event(), asyncio.Event()
    real = rig.manager.apply_config

    async def slow(cfg):
        entered.set()
        await release.wait()
        await real(cfg)

    monkeypatch.setattr(rig.manager, "apply_config", slow)
    assert rig.watcher.remote_write_source(SERIAL, RAW) == "plc1"
    reload_task = asyncio.create_task(rig.watcher.reload_now())
    await asyncio.wait_for(entered.wait(), 2.0)

    assert rig.watcher.remote_write_source(SERIAL, RAW) is None         # fail-closed mid-apply
    rig.send(cmd_msg())
    await rig.settle()
    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied" in line and "nạp lại cấu hình" in line

    release.set()
    await reload_task
    assert rig.watcher.remote_write_source(SERIAL, RAW) == "plc1"
    rig.send(cmd_msg(value=2))
    await rig.settle()
    assert rig.calls == [(RAW, "write", 2)]


async def test_remote_write_stays_closed_after_apply_config_raises_until_a_successful_apply(
        approved, caplog, monkeypatch):
    # Round 2 (reviewer 15b finding 1): the flag is cleared ONLY on success. A failed apply may
    # have changed routes/drivers while `_current` (the permission list) is still the old one.
    rig = approved
    real = rig.manager.apply_config
    state = {"fail": True}

    async def flaky(cfg):
        if state["fail"]:
            raise RuntimeError("driver exploded")
        await real(cfg)

    monkeypatch.setattr(rig.manager, "apply_config", flaky)
    await rig.watcher.reload_now()

    assert rig.watcher.status()["state"] == "error"
    assert rig.watcher.remote_write_source(SERIAL, RAW) is None         # fail-closed, not reopened
    rig.send(cmd_msg())
    await rig.settle()
    assert rig.calls == [] and "nạp lại cấu hình" in audits(caplog)[-1]

    state["fail"] = False                                  # the next SUCCESSFUL apply reopens
    await rig.watcher.reload_now()
    assert rig.watcher.status()["state"] == "ok"
    assert rig.watcher.remote_write_source(SERIAL, RAW) == "plc1"
    rig.send(cmd_msg(value=2))
    await rig.settle()
    assert rig.calls == [(RAW, "write", 2)]


async def test_remote_write_stays_closed_after_apply_config_is_cancelled_until_a_successful_apply(
        approved, monkeypatch):
    rig = approved
    real = rig.manager.apply_config
    entered = asyncio.Event()
    state = {"hang": True}

    async def hang_once(cfg):
        if state["hang"]:
            entered.set()
            await asyncio.Event().wait()
        await real(cfg)

    monkeypatch.setattr(rig.manager, "apply_config", hang_once)
    task = asyncio.create_task(rig.watcher.reload_now())
    await asyncio.wait_for(entered.wait(), 2.0)
    assert rig.watcher.remote_write_source(SERIAL, RAW) is None

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert rig.watcher.remote_write_source(SERIAL, RAW) is None         # stays closed after the cancel
    rig.send(cmd_msg())
    await rig.settle()
    assert rig.calls == []

    state["hang"] = False
    await rig.watcher.reload_now()
    assert rig.watcher.remote_write_source(SERIAL, RAW) == "plc1"
    rig.send(cmd_msg(value=3))
    await rig.settle()
    assert rig.calls == [(RAW, "write", 3)]


async def test_a_poll_cancelled_mid_apply_after_the_permission_was_removed_lets_no_write_through(
        make_rig, caplog, monkeypatch):
    # The reviewer's scenario: two sources; the file is edited to REMOVE the permission of S1's
    # RAW channel while S2's change makes the apply slow; the poll is cancelled mid-apply. The old
    # permission list must NOT let a write through to the (possibly re-routed) driver.
    rig = await make_rig(sources=[sim_src(), sim_src("plc2", "PLC-2", ("c",), remote=None)])
    rig.approve()
    rev = {"sources": [sim_src(remote=[RAW2]),                        # S1: RAW permission removed
                       sim_src("plc2", "PLC-2", ("c",), remote=None) | {"poll_ms": 30000}]}   # S2 changes
    rig.srcpath.write_text(json.dumps(rev))
    real = rig.manager.apply_config
    entered = asyncio.Event()
    state = {"hang": True}

    async def slow(cfg):
        if state["hang"]:
            entered.set()
            await asyncio.Event().wait()                           # S2 restart is "slow"
        await real(cfg)

    monkeypatch.setattr(rig.manager, "apply_config", slow)
    task = asyncio.create_task(rig.watcher.poll_once())
    await asyncio.wait_for(entered.wait(), 2.0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    rig.send(cmd_msg(value=1))                                     # RAW: permission was removed
    rig.send(cmd_msg(channel=ODOO_CH2, value=2))                   # RAW2: still permitted in the NEW file
    await rig.settle()
    assert rig.calls == []                                         # both denied: the list is not trusted
    assert all("-> denied" in l and "nạp lại cấu hình" in l for l in audits(caplog))

    state["hang"] = False
    await rig.watcher.reload_now()                                 # a successful apply of the new file
    rig.send(cmd_msg(value=3))
    rig.send(cmd_msg(channel=ODOO_CH2, value=4))
    await rig.settle()
    assert rig.calls == [(RAW2, "write", 4)]                       # only the still-permitted channel


async def test_before_the_first_load_nothing_may_be_written_remotely():
    watcher = AcmConfigWatcher(SourceManager(lambda *a, **k: None))

    assert watcher.remote_write_source(SERIAL, RAW) is None


def test_the_parsed_config_maps_each_allow_listed_channel_to_its_source():
    cfg = parse_sources(json.dumps({"sources": [
        sim_src("a", "S1", channels=("c1", "c2"), remote=("c1",)),
        sim_src("b", "S2", channels=("c1",), remote=None)]}))

    assert cfg.remote_sources == {("S1", "c1"): "a"}
    assert cfg.remote_write == frozenset({("S1", "c1")})


# ======================================================================
# 5. values
# ======================================================================
BAD_VALUES = [
    ("nan", "NaN"), ("inf", "Infinity"), ("neg_inf", "-Infinity"), ("1e999", "1e999"),
    ("-1e999", "-1e999"), ("u64_over", str(2 ** 64)), ("i64_under", str(-2 ** 63 - 1)),
    ("huge_int", "1" + "0" * 400), ("list", "[1]"), ("empty_list", "[]"), ("dict", '{"a":1}'),
    ("null", "null"), ("long_str", '"' + "x" * (VALUE_STR_MAX + 1) + '"'), ("nan_in_list", "[NaN]"),
]


@pytest.mark.parametrize("text", [t for _, t in BAD_VALUES], ids=[i for i, _ in BAD_VALUES])
async def test_a_bad_value_is_denied_and_audited_without_raising(approved, caplog, text):
    rig = approved

    rig.send(raw_cmd(text))
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied (value" in line


async def test_a_cmd_without_a_value_is_denied(approved, caplog):
    rig = approved
    msg = cmd_msg()
    del msg["value"]

    rig.send(msg)
    await rig.settle()

    assert rig.calls == [] and "denied (value" in audits(caplog)[0]


@pytest.mark.parametrize("over", [
    {"serial": ""}, {"channel": ""}, {"serial": None}, {"channel": None}, {"serial": 5},
    {"channel": ["a"]}, {"serial": {"a": 1}}, {"serial": True},
    {"serial": "s" * (ID_MAX + 1)}, {"channel": "c" * (ID_MAX + 1)},
], ids=["empty-serial", "empty-channel", "none-serial", "none-channel", "int-serial",
        "list-channel", "dict-serial", "bool-serial", "long-serial", "long-channel"])
async def test_a_missing_non_string_or_overlong_serial_or_channel_is_denied(approved, caplog, over):
    rig = approved

    rig.send(cmd_msg(**over))
    await rig.settle()

    assert rig.calls == []
    [line] = audits(caplog)
    assert "denied (serial/channel phải là chuỗi không rỗng, <= %d ký tự)" % ID_MAX in line
    assert rig.down._recent == {}                         # an over-long key never enters the table


async def test_a_serial_and_channel_of_exactly_the_limit_pass_the_cheap_gate(approved, caplog):
    rig = approved

    rig.send(cmd_msg(serial="s" * ID_MAX, channel="c" * ID_MAX))
    await rig.settle()

    [line] = audits(caplog)
    assert "denied (node hoặc kênh không có trên edge này)" in line      # reached the authoriser
    assert rig.calls == []


# ======================================================================
# 6. duplicate suppression
# ======================================================================
async def test_the_same_cmd_twice_inside_the_window_writes_once(make_rig, caplog):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.values() == [1]
    lines = audits(caplog)
    # the duplicate is refused synchronously, the first one is written later by its task
    assert sorted(l.split(" -> ", 1)[1].split(" ")[0] for l in lines) == ["accepted", "suppressed"]


async def test_a_different_value_or_channel_is_not_a_duplicate(make_rig):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    rig.send(cmd_msg(channel=ODOO_CH2, value=1))
    await rig.settle()

    assert rig.calls == [(RAW, "write", 1), (RAW, "write", 2), (RAW2, "write", 1)]


async def test_true_and_one_are_not_duplicates_of_each_other(make_rig):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=True))
    await rig.settle()

    assert len(rig.calls) == 2


async def test_the_window_edge_is_inclusive_of_the_new_write(make_rig):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()
    rig.send(cmd_msg(value=1))
    await rig.settle()

    rig.clock.t += 1.99
    rig.send(cmd_msg(value=1))
    await rig.settle()
    assert rig.values() == [1]                           # 1.99 s later: still a duplicate

    rig.clock.t += 0.01                                  # exactly 2.0 s after the first
    rig.send(cmd_msg(value=1))
    await rig.settle()
    assert rig.values() == [1, 1]                        # the window is over: written again


@pytest.mark.parametrize("window", [0.0, 0, -1.0])
async def test_a_non_positive_window_disables_suppression(make_rig, window):
    rig = await make_rig(suppress_s=window)
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.values() == [1, 1]
    assert rig.down._recent == {}


async def test_an_infinite_suppression_window_never_suppresses(make_rig):
    # an `inf` window would never expire its entries: it must disable suppression, not make it forever
    rig = await make_rig(suppress_s=float("inf"))
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.values() == [1, 1]
    assert rig.down._recent == {}


async def test_on_off_on_inside_the_window_runs_all_three(make_rig):
    # Round 2: a cmd is dropped only if the LAST cmd of THAT channel has the same value.
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    for v in (True, False, True):
        rig.send(cmd_msg(value=v))
        await rig.settle()

    assert rig.values() == [True, False, True]


async def test_on_on_off_off_runs_only_the_changes(make_rig, caplog):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    for v in (True, True, False, False):
        rig.send(cmd_msg(value=v))
        await rig.settle()

    assert rig.values() == [True, False]
    outcomes = [l.split(" -> ", 1)[1].split(" ")[0] for l in audits(caplog)]
    assert outcomes == ["accepted", "suppressed", "accepted", "suppressed"]
    assert all("trùng lệnh vừa nhận" in l for l in audits(caplog) if "-> suppressed" in l)


async def test_a_duplicate_does_not_extend_the_window(make_rig):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()
    rig.send(cmd_msg(value=1))
    await rig.settle()

    rig.clock.t += 1.5
    rig.send(cmd_msg(value=1))                           # suppressed; must NOT restart the window
    await rig.settle()
    rig.clock.t += 0.5                                   # 2.0 s after the FIRST receipt
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.values() == [1, 1]


async def test_a_channels_last_value_is_per_channel(make_rig):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(channel=ODOO_CH2, value=1))         # the same value on ANOTHER channel
    await rig.settle()

    assert rig.calls == [(RAW, "write", 1), (RAW2, "write", 1)]


def _ghost(i):
    return cmd_msg(channel="ghost%d" % i, value=1)       # passes the cheap gates, denied when authorised


async def test_the_suppression_table_is_bounded_by_distinct_channels(make_rig, caplog):
    rig = await make_rig(suppress_s=60.0)
    rig.approve()
    rig.send(cmd_msg(value=1))                           # the real channel takes slot 1
    await rig.settle()
    for start in range(1, SUPPRESS_KEYS_MAX, 8):         # small batches: the pending cap is 16
        for i in range(start, min(start + 8, SUPPRESS_KEYS_MAX)):
            rig.send(_ghost(i))
        await rig.settle()
    assert len(rig.down._recent) == SUPPRESS_KEYS_MAX

    rig.send(_ghost(SUPPRESS_KEYS_MAX + 1))              # a NEW channel past the ceiling
    rig.send(cmd_msg(channel=ODOO_CH2, value=1))         # another real NEW channel
    await rig.settle()
    ceiling = [l for l in audits(caplog) if "quá nhiều kênh" in l]
    assert len(ceiling) == 2 and all("-> suppressed" in l for l in ceiling)
    assert rig.calls == [(RAW, "write", 1)]              # the ceiling refused it
    assert len(rig.down._recent) == SUPPRESS_KEYS_MAX

    rig.send(cmd_msg(value=2))                           # an EXISTING channel with a new value still runs
    await rig.settle()
    assert rig.values() == [1, 2]
    assert len(rig.down._recent) == SUPPRESS_KEYS_MAX

    rig.clock.t += 60.0                                  # the window passed: the table drains
    rig.send(cmd_msg(channel=ODOO_CH2, value=1))
    await rig.settle()
    assert rig.values() == [1, 2, 1] and rig.calls[-1][0] == RAW2
    assert len(rig.down._recent) == 1


async def test_a_cmd_denied_for_a_full_queue_takes_no_suppression_slot(make_rig, caplog):
    rig = await make_rig(suppress_s=60.0)
    rig.approve()
    rig.gate = asyncio.Event()
    for v in range(1, CMD_MAX_PENDING + 1):
        rig.send(cmd_msg(value=v))
    rig.send(cmd_msg(value=CMD_MAX_PENDING + 1))          # queue full: denied
    assert [l for l in audits(caplog) if "hàng đợi" in l and "value=17 " in l]
    assert rig.down._recent[(ODOO_SERIAL, ODOO_CH)][0] == str(CMD_MAX_PENDING)   # last ACCEPTED value
    rig.gate.set()
    await rig.settle()

    rig.send(cmd_msg(value=CMD_MAX_PENDING + 1))          # the redelivery is NOT suppressed
    await rig.settle()

    assert rig.values()[-1] == CMD_MAX_PENDING + 1


async def test_a_value_the_edge_rejects_does_not_use_a_suppression_slot(make_rig, caplog):
    rig = await make_rig(suppress_s=2.0)
    rig.approve()

    rig.send(raw_cmd("[1]"))
    rig.send(raw_cmd("[1]"))
    await rig.settle()

    assert all("denied (value" in l for l in audits(caplog)) and len(audits(caplog)) == 2
    assert rig.down._recent == {}


# ======================================================================
# 7. malformed messages
# ======================================================================
MALFORMED = [
    ("empty", b""), ("not_json", b"not json at all"), ("bad_utf8", b"\xff\xfe\x00{"),
    ("truncated", b'{"type":"cmd"'), ("json_list", b"[1,2]"), ("json_number", b"5"),
    ("json_string", b'"cmd"'), ("json_null", b"null"), ("json_true", b"true"),
    ("empty_object", b"{}"), ("type_int", b'{"type":5}'), ("type_null", b'{"type":null}'),
    ("type_list", b'{"type":["cmd"]}'), ("type_dict", b'{"type":{"a":1}}'),
    ("type_unknown", b'{"type":"nope"}'), ("type_case", b'{"type":"CMD","serial":"x"}'),
    ("deep_list", b"[" * 100000 + b"]" * 100000),
    ("deep_object", b'{"type":"cmd","value":' + b'{"a":' * 50000 + b"1" + b"}" * 50000 + b"}"),
]


@pytest.mark.parametrize("payload", [p for _, p in MALFORMED], ids=[i for i, _ in MALFORMED])
async def test_a_malformed_message_is_logged_and_changes_nothing(approved, caplog, payload):
    rig = approved
    before = rig.nodes.view()

    rig.down.handle(payload)                              # must never raise
    await rig.settle()

    assert rig.calls == []
    assert rig.nodes.view() == before
    assert rig.nodes.auto_approve is None
    warnings = down_records(caplog, logging.WARNING)
    assert len(warnings) == 1 and warnings[0].getMessage().startswith("acm down: bỏ ")
    assert audits(caplog) == []


@pytest.mark.parametrize("kind", ["config", "ota"])
async def test_config_and_ota_are_logged_and_ignored(approved, caplog, kind):
    rig = approved
    before = rig.nodes.view()

    rig.send({"type": kind, "serial": ODOO_SERIAL, "payload": {"x": 1}})
    await rig.settle()

    assert rig.calls == [] and rig.nodes.view() == before
    infos = down_records(caplog, logging.INFO)
    assert len(infos) == 1 and kind in infos[0].getMessage()
    assert down_records(caplog, logging.WARNING) == []


async def test_a_log_line_cannot_be_forged_through_the_serial_or_channel(approved, caplog):
    rig = approved

    rig.send(cmd_msg(serial="x\nacm cmd: serial='ACM-PLC-1' -> accepted", channel="c\r\nFORGED"))
    rig.send({"type": "claim_decision", "serial": "a\nFORGED", "status": "b\nFORGED",
              "secret_sha256": "c"})
    rig.send({"type": "node_revoke", "serial": "d\nFORGED"})
    rig.send({"type": "l\nFORGED"})
    await rig.settle()

    for record in caplog.records:
        if record.name == DOWN_LOGGER:
            assert "\n" not in record.getMessage() and "\r" not in record.getMessage()


# ======================================================================
# 8. oversize `_down` at the hub
# ======================================================================
TOPIC = "acm/line_01/_down"


def _msg(payload, topic=TOPIC, **attrs):
    """A paho-shaped message. Without `retain=` the object has NO `retain` attribute at all."""
    return types.SimpleNamespace(topic=topic, payload=payload, **attrs)


def _hub_warnings(caplog):
    return [r for r in caplog.records if r.name == "edge.acm.hub" and r.levelno == logging.WARNING
            and "_down" in r.getMessage() and "retained" not in r.getMessage()]


def _retained_warnings(caplog):
    return [r for r in caplog.records if r.name == "edge.acm.hub" and r.levelno == logging.WARNING
            and "retained" in r.getMessage()]


@pytest.mark.parametrize("flag", [True, 1], ids=["bool", "paho-int"])
def test_a_retained_down_is_dropped_with_a_warning_every_time_and_never_delivered(hubs, caplog,
                                                                                 flag):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()
    payload = b'{"type":"cmd","serial":"SECRET-SERIAL","channel":"c","value":1}'

    for _ in range(3):
        client.on_message(client, None, _msg(payload, retain=flag))

    assert got == []
    assert len(_retained_warnings(caplog)) == 3             # not throttled
    assert "SECRET-SERIAL" not in log_text(caplog)           # the payload is never logged
    assert str(len(payload)) in _retained_warnings(caplog)[0].getMessage()


@pytest.mark.parametrize("attrs", [{"retain": False}, {"retain": 0}, {}],
                         ids=["retain-false", "retain-zero", "no-attribute"])
def test_a_non_retained_down_is_delivered_even_without_a_retain_attribute(hubs, caplog, attrs):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    client.on_message(client, None, _msg(b'{"a":1}', **attrs))

    assert got == [b'{"a":1}'] and _retained_warnings(caplog) == []


def test_a_retained_message_on_another_topic_is_not_a_down_warning(hubs, caplog):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    client.on_message(client, None, _msg(b"x", topic="acm/line_01/_rec", retain=True))

    assert got == [] and _retained_warnings(caplog) == []


def test_a_retained_oversize_down_gets_the_retained_warning_and_no_oversize_stamp(hubs, caplog):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    client.on_message(client, None, _msg(b"x" * (DOWN_MAX_BYTES + 1), retain=True))

    assert got == [] and len(_retained_warnings(caplog)) == 1 and _hub_warnings(caplog) == []


def test_an_oversize_down_is_logged_once_and_not_delivered(hubs, caplog):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()
    big = b"SECRET-PAYLOAD-" * 5000
    assert len(big) > DOWN_MAX_BYTES

    for _ in range(3):
        client.on_message(client, None, _msg(big))

    assert got == []
    [warn] = _hub_warnings(caplog)                        # throttled: three drops, ONE line
    assert str(len(big)) in warn.getMessage() and str(DOWN_MAX_BYTES) in warn.getMessage()
    assert "SECRET-PAYLOAD" not in log_text(caplog)       # the payload is never logged


def test_an_oversize_down_is_logged_again_after_the_throttle_window(hubs, caplog):
    import time
    hub, client = hubs(on_down=lambda p: None)
    hub.start()
    big = b"x" * (DOWN_MAX_BYTES + 1)
    client.on_message(client, None, _msg(big))
    assert len(_hub_warnings(caplog)) == 1

    hub._down_big_at = time.monotonic() - DOWN_WARN_EVERY_S + 5.0      # 5 s short of the window
    client.on_message(client, None, _msg(big))
    assert len(_hub_warnings(caplog)) == 1

    hub._down_big_at = time.monotonic() - DOWN_WARN_EVERY_S - 1.0
    client.on_message(client, None, _msg(big))
    assert len(_hub_warnings(caplog)) == 2


def test_a_down_of_exactly_the_limit_is_delivered_and_one_byte_more_is_not(hubs, caplog):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    client.on_message(client, None, _msg(b"y" * DOWN_MAX_BYTES))
    assert got == [b"y" * DOWN_MAX_BYTES] and _hub_warnings(caplog) == []

    client.on_message(client, None, _msg(b"z" * (DOWN_MAX_BYTES + 1)))
    assert got == [b"y" * DOWN_MAX_BYTES] and len(_hub_warnings(caplog)) == 1


def test_an_oversize_message_on_another_topic_is_not_a_down_warning(hubs, caplog):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    client.on_message(client, None, _msg(b"x" * (DOWN_MAX_BYTES + 1), topic="acm/line_01/_rec"))

    assert got == [] and _hub_warnings(caplog) == []


# ======================================================================
# 9. claim_decision / node_revoke
# ======================================================================
def decision(status="approved", serial=ODOO_SERIAL, **kw):
    msg = {"type": "claim_decision", "serial": serial, "status": status}
    msg.update(kw)
    return msg


async def test_an_approved_decision_with_the_nodes_own_secret_is_applied_and_persisted(make_rig,
                                                                                     caplog):
    rig = await make_rig()
    assert rig.state() == "pending"

    rig.send(decision("approved", secret_sha256=rig.sha()))

    assert rig.state() == "approved"
    assert rig.nodes.wire(SERIAL, RAW) == (ODOO_SERIAL, ODOO_CH)
    assert rig.state(nodes=AcmNodes(Store(rig.dbpath))) == "approved"        # survives a restart
    assert [r.levelno for r in down_records(caplog)] == [logging.INFO]


async def test_a_rejected_decision_with_the_right_secret_blocks_the_node(approved):
    rig = approved
    rig.send(decision("rejected", secret_sha256=rig.sha()))

    assert rig.state() == "rejected"
    assert rig.nodes.wire(SERIAL, RAW) is None
    assert ODOO_SERIAL not in [n["acm_serial"] for n in rig.nodes.hub_nodes()]
    assert ODOO_SERIAL in rig.nodes.blocked_serials()
    assert rig.state(nodes=AcmNodes(Store(rig.dbpath))) == "rejected"


async def test_a_rejected_decision_for_another_request_leaves_an_approved_node_flowing(approved,
                                                                                     caplog):
    rig = approved
    other = "deadbeef" * 8

    rig.send(decision("rejected", secret_sha256=other))

    assert rig.state() == "approved"
    assert rig.nodes.wire(SERIAL, RAW) == (ODOO_SERIAL, ODOO_CH)
    assert ODOO_SERIAL in [n["acm_serial"] for n in rig.nodes.hub_nodes()]
    assert ODOO_SERIAL not in rig.nodes.blocked_serials()
    [warn] = down_records(caplog, logging.WARNING)
    assert "secret_mismatch" in warn.getMessage()
    assert other not in log_text(caplog)


@pytest.mark.parametrize("status", ["approved", "rejected"])
@pytest.mark.parametrize("secret", [
    "absent", None, "", "abc", "z" * 64, "A" * 64, "a" * 63, "a" * 65, 12345, ["a" * 64],
    {"x": "a" * 64}, True,
], ids=lambda s: "absent" if s == "absent" else repr(s)[:20])
async def test_a_wrong_absent_or_malformed_secret_is_ignored_with_a_warning(make_rig, caplog,
                                                                            status, secret):
    rig = await make_rig()
    rig.sha()                                             # the node has a secret on disk
    msg = decision(status)
    if secret != "absent":  # secret-allow: test sentinel
        msg["secret_sha256"] = secret  # secret-allow: test fixture value

    rig.send(msg)

    assert rig.state() == "pending"
    [warn] = down_records(caplog, logging.WARNING)
    assert "bad_secret" in warn.getMessage()


async def test_an_uppercase_form_of_the_right_secret_is_not_accepted(make_rig):
    rig = await make_rig()

    rig.send(decision("approved", secret_sha256=rig.sha().upper()))

    assert rig.state() == "pending"


async def test_a_secret_that_differs_only_in_its_last_char_is_rejected(make_rig, caplog):
    rig = await make_rig()
    sha = rig.sha()
    bad = sha[:-1] + ("0" if sha[-1] != "0" else "1")

    rig.send(decision("approved", secret_sha256=bad))

    assert rig.state() == "pending"
    assert "secret_mismatch" in down_records(caplog)[0].getMessage()


async def test_another_nodes_secret_does_not_decide_this_node(make_rig, caplog):
    rig = await make_rig(sources=[sim_src(), sim_src("plc2", "PLC-2", ("c",), remote=None)])
    rig.sha()

    rig.send(decision("approved", serial=ODOO_SERIAL, secret_sha256=rig.sha(PREFIX + "PLC-2")))

    assert rig.state(ODOO_SERIAL) == "pending" and rig.state(PREFIX + "PLC-2") == "pending"
    assert "secret_mismatch" in down_records(caplog, logging.WARNING)[0].getMessage()


async def test_a_node_without_a_stored_secret_is_not_decided(make_rig, caplog):
    rig = await make_rig()
    rig.sha()                                             # secrets exist for the first node only
    rig.nodes.observe("NEW-1", "temp")
    assert rig.nodes.assign_serials() and rig.nodes.flush()

    rig.send(decision("approved", serial=PREFIX + "NEW-1", secret_sha256="a" * 64))

    assert rig.state(PREFIX + "NEW-1") == "pending"
    assert "no_secret" in down_records(caplog, logging.WARNING)[0].getMessage()


@pytest.mark.parametrize("serial", ["ACM-NOPE", "", None, 5, ["x"], SERIAL],
                         ids=["unknown", "empty", "none", "int", "list", "edge-name"])
async def test_a_decision_for_an_unknown_node_is_ignored_with_a_warning(make_rig, caplog, serial):
    rig = await make_rig()
    before = rig.nodes.view()

    rig.send(decision("approved", serial=serial, secret_sha256=rig.sha()))

    assert rig.nodes.view() == before
    [warn] = down_records(caplog, logging.WARNING)
    assert "unknown_node" in warn.getMessage()


async def test_an_empty_serial_never_matches_a_node_that_has_no_odoo_serial_yet(make_rig, caplog):
    rig = await make_rig()
    sha = rig.sha()
    rig.nodes.observe("LATE-1", "temp")                    # observed, `assign_serials()` not run yet
    unassigned = [i for i in rig.nodes.view()["items"] if i["acm_serial"] == ""]
    assert [i["serial"] for i in unassigned] == ["LATE-1"]

    rig.send(decision("approved", serial="", secret_sha256=sha))
    rig.send({"type": "node_revoke", "serial": ""})
    rig.send(cmd_msg(serial=""))
    await rig.settle()

    assert [i["state"] for i in rig.nodes.view()["items"] if i["serial"] == "LATE-1"] == ["pending"]
    assert rig.nodes.command_target("", "temp") is None
    assert len(down_records(caplog, logging.WARNING)) == 2
    assert rig.calls == []


@pytest.mark.parametrize("status", ["pending", "APPROVED", "revoked", "", None, 5, ["approved"],
                                    {"a": 1}])
async def test_a_bad_status_is_ignored_with_a_warning(make_rig, caplog, status):
    rig = await make_rig()

    rig.send(decision(status, secret_sha256=rig.sha()))

    assert rig.state() == "pending"
    [warn] = down_records(caplog, logging.WARNING)
    assert "bad_status" in warn.getMessage()


async def test_a_decision_that_changes_nothing_is_not_a_warning(approved, caplog):
    rig = approved

    rig.send(decision("approved", secret_sha256=rig.sha()))

    assert rig.state() == "approved"
    assert down_records(caplog, logging.WARNING) == []
    assert "unchanged" in down_records(caplog, logging.INFO)[0].getMessage()


async def test_a_node_whose_state_cannot_be_trusted_is_not_decided(make_rig, caplog):
    rig = await make_rig()
    sha = rig.sha()
    rig.nodes.load_error = True

    rig.send(decision("approved", secret_sha256=sha))

    assert rig.state() == "pending"
    assert "error" in down_records(caplog, logging.WARNING)[0].getMessage()


async def test_node_revoke_blocks_the_node_and_re_approval_brings_it_back(approved, caplog):
    rig = approved
    assert rig.nodes.wire(SERIAL, RAW) is not None

    rig.send({"type": "node_revoke", "serial": ODOO_SERIAL})

    assert rig.state() == "revoked"
    # persisted at once (checked BEFORE hub_nodes()/prepare(), which would flush anyway)
    assert rig.state(nodes=AcmNodes(Store(rig.dbpath))) == "revoked"
    assert rig.nodes.wire(SERIAL, RAW) is None
    assert ODOO_SERIAL not in [n["acm_serial"] for n in rig.nodes.hub_nodes()]
    assert ODOO_SERIAL in rig.nodes.blocked_serials()
    rig.send(cmd_msg())
    await rig.settle()
    assert rig.calls == []                                 # a revoked node takes no cmd

    rig.send(decision("approved", secret_sha256=rig.sha()))

    assert rig.state() == "approved"
    assert rig.nodes.wire(SERIAL, RAW) == (ODOO_SERIAL, ODOO_CH)
    assert ODOO_SERIAL in [n["acm_serial"] for n in rig.nodes.hub_nodes()]
    assert ODOO_SERIAL not in rig.nodes.blocked_serials()
    rig.send(cmd_msg(value=4))
    await rig.settle()
    assert rig.values() == [4]


@pytest.mark.parametrize("serial", ["ACM-NOPE", "", None, 5, ["x"], SERIAL],
                         ids=["unknown", "empty", "none", "int", "list", "edge-name"])
async def test_node_revoke_of_an_unknown_serial_is_ignored_with_a_warning(approved, caplog,
                                                                         serial):
    rig = approved
    before = rig.nodes.view()

    rig.send({"type": "node_revoke", "serial": serial})

    assert rig.nodes.view() == before and rig.state() == "approved"
    [warn] = down_records(caplog, logging.WARNING)
    assert "unknown_node" in warn.getMessage()


async def test_node_revoke_twice_is_unchanged_not_a_warning(approved, caplog):
    rig = approved
    rig.send({"type": "node_revoke", "serial": ODOO_SERIAL})
    caplog.clear()

    rig.send({"type": "node_revoke", "serial": ODOO_SERIAL})

    assert rig.state() == "revoked"
    assert down_records(caplog, logging.WARNING) == []


# ======================================================================
# 10. auto_approve
# ======================================================================
async def test_auto_approve_is_applied_and_shown_in_the_view(make_rig):
    rig = await make_rig()
    assert rig.nodes.view()["auto_approve"] is None

    rig.send({"type": "auto_approve", "on": True})
    assert rig.nodes.auto_approve is True and rig.nodes.view()["auto_approve"] is True

    rig.send({"type": "auto_approve", "on": False})
    assert rig.nodes.auto_approve is False and rig.nodes.view()["auto_approve"] is False
    assert rig.state() == "pending"                       # display only: it never approves a node


@pytest.mark.parametrize("on", [1, 0, "true", "false", None, [True], {"a": 1}, 1.0, "absent"],
                         ids=repr)
async def test_a_non_bool_auto_approve_is_ignored_with_a_warning(make_rig, caplog, on):
    rig = await make_rig()
    rig.send({"type": "auto_approve", "on": True})
    caplog.clear()
    msg = {"type": "auto_approve"}
    if on != "absent":
        msg["on"] = on

    rig.send(msg)

    assert rig.nodes.auto_approve is True                 # unchanged
    assert len(down_records(caplog, logging.WARNING)) == 1


# ======================================================================
# 11. audit lines, no secrets
# ======================================================================
async def test_every_attempt_has_exactly_one_audit_line_with_serial_channel_and_reason(
        make_rig, caplog):
    rig = await make_rig(suppress_s=2.0)

    for step in ("pending", "accepted", "suppressed", "off-list", "bad-value", "switch-off"):
        if step == "accepted":
            rig.approve()
        elif step == "switch-off":
            settings.acm_commands = False
        msg = {"pending": cmd_msg(value=1), "accepted": cmd_msg(value=2),
               "suppressed": cmd_msg(value=2), "off-list": cmd_msg(channel="temp", value=3),
               "bad-value": raw_cmd("NaN"), "switch-off": cmd_msg(value=4)}[step]
        rig.send(msg)
        await rig.settle()                                 # one attempt at a time: stable order

    lines = audits(caplog)
    assert len(lines) == 6
    for line in lines:
        assert ODOO_SERIAL in line and "channel=" in line and "value=" in line
        assert "->" in line
    outcomes = [l.split(" -> ", 1)[1] for l in lines]
    assert [o.split(" ")[0] for o in outcomes] == [
        "denied", "accepted", "suppressed", "denied", "denied", "denied"]
    assert rig.values() == [2]
    audit_records = [r for r in down_records(caplog) if r.getMessage() in lines]
    assert len(audit_records) == 6 and all(r.levelno == logging.INFO for r in audit_records)


async def test_no_secret_hash_or_key_ever_reaches_a_log_record(make_rig, caplog):
    rig = await make_rig()
    secret, sha = rig.secret(), rig.sha()
    attacker = "ab12cd34" * 8

    rig.send(decision("approved", secret_sha256=attacker))             # mismatch
    rig.send(decision("approved", secret_sha256=sha))                  # applied
    rig.send(decision("rejected", secret_sha256="not-hex"))  # secret-allow: malformed fixture
    rig.send(decision("approved", secret_sha256=sha))                  # unchanged
    rig.send(cmd_msg(value=7))
    await rig.settle()

    text = log_text(caplog)
    for needle in (secret, sha, attacker, "not-hex"):
        assert needle not in text
    assert rig.values() == [7]


# ======================================================================
# 12. serialisation, pending cap, stale, stop
# ======================================================================
async def test_two_cmds_arriving_together_run_one_after_the_other_in_arrival_order(approved):
    rig = approved
    rig.gate = asyncio.Event()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    await rig.started()
    assert rig.events == [("start", 1)]                    # the second does not start mid-write

    rig.gate.set()
    await rig.settle()
    assert rig.events == [("start", 1), ("end", 1), ("start", 2), ("end", 2)]


async def test_many_cmds_are_written_in_arrival_order(approved):
    rig = approved

    for v in range(1, 11):
        rig.send(cmd_msg(value=v))
    await rig.settle()

    assert rig.values() == list(range(1, 11))


async def test_the_pending_cap_denies_the_cmd_after_the_sixteenth(approved, caplog):
    rig = approved
    rig.gate = asyncio.Event()

    for v in range(1, CMD_MAX_PENDING + 1):               # 1 running + 15 waiting
        rig.send(cmd_msg(value=v))
    rig.send(cmd_msg(value=CMD_MAX_PENDING + 1))           # the 17th
    await rig.started()

    assert len(rig.down._tasks) == CMD_MAX_PENDING
    full = [l for l in audits(caplog) if "-> denied" in l and "hàng đợi" in l]
    assert len(full) == 1 and "value=17 " in full[0]
    rig.gate.set()
    await rig.settle()

    assert rig.values() == list(range(1, CMD_MAX_PENDING + 1))     # the 17th was never written
    rig.send(cmd_msg(value=99))                                     # room again after the drain
    await rig.settle()
    assert rig.values()[-1] == 99


async def test_a_cmd_that_waited_longer_than_the_limit_is_denied_as_stale(make_rig, caplog):
    rig = await make_rig()
    rig.approve()
    rig.gate = asyncio.Event()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    await rig.started()
    rig.clock.t += CMD_MAX_WAIT_S + 0.5
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1]
    last = audits(caplog)[-1]
    assert "-> denied" in last and "quá hạn" in last
    assert [r for r in results(caplog)] and len(results(caplog)) == 1


async def test_a_cmd_that_waited_exactly_the_limit_is_still_written(make_rig):
    rig = await make_rig()
    rig.approve()
    rig.gate = asyncio.Event()

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    await rig.started()
    rig.clock.t += CMD_MAX_WAIT_S                          # not MORE than the limit
    rig.gate.set()
    await rig.settle()

    assert rig.values() == [1, 2]


async def test_stop_cancels_running_and_pending_cmds_and_refuses_later_ones(approved, caplog):
    rig = approved
    rig.gate = asyncio.Event()
    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    rig.send(cmd_msg(value=3))
    await rig.started()
    assert rig.values() == [1]

    await asyncio.wait_for(rig.down.stop(), 2.0)

    assert rig.down._tasks == set()
    rig.send(cmd_msg(value=4))
    rig.gate.set()
    await rig.tick()
    assert rig.values() == [1]                              # 2, 3 never started; 4 refused
    assert rig.events == [("start", 1)]                     # cancelled mid-write: no "end", no result
    assert results(caplog) == []
    assert "đang dừng" in audits(caplog)[-1] and "-> denied" in audits(caplog)[-1]
    # Round 2: a write cancelled after "accepted" says so (the outcome on the PLC is unknown);
    # tasks cancelled while still waiting for the lock were never accepted and log nothing.
    cancelled = [l for l in audits(caplog) if "-> cancelled" in l]
    assert len(cancelled) == 1 and "value=1 " in cancelled[0]
    assert "kết quả ghi không rõ" in cancelled[0]
    assert not [l for l in audits(caplog) if "value=2 " in l or "value=3 " in l]


async def test_stop_then_start_accepts_commands_again(approved, caplog):
    rig = approved
    await rig.down.stop()
    rig.send(cmd_msg(value=1))
    assert rig.calls == [] and "đang dừng" in audits(caplog)[-1]

    rig.down.start()
    rig.send(cmd_msg(value=2))
    await rig.settle()

    assert rig.calls == [(RAW, "write", 2)]


async def test_an_exception_in_authorize_is_logged_with_a_traceback_and_the_next_cmd_runs(
        approved, caplog, monkeypatch):
    rig = approved
    real = rig.down._authorize
    state = {"n": 0}

    def flaky(serial, channel, value):
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("authorise bug")
        return real(serial, channel, value)

    monkeypatch.setattr(rig.down, "_authorize", flaky)

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    await rig.settle()

    assert rig.values() == [2]                             # no write for the failed one, lock not stuck
    errors = [r for r in down_records(caplog, logging.ERROR) if r.exc_info]
    assert len(errors) == 1 and "authorise bug" in str(errors[0].exc_info[1])


async def test_stop_with_nothing_pending_is_harmless_and_idempotent(approved):
    rig = approved

    await rig.down.stop()
    await rig.down.stop()

    assert rig.calls == []


async def test_a_stopped_down_refuses_a_cmd_even_when_the_switch_is_off(make_rig, caplog):
    rig = await make_rig(commands=False)
    await rig.down.stop()

    rig.send(cmd_msg())

    assert "đang dừng" in audits(caplog)[0]


async def test_a_driver_timeout_is_reported_unknown_and_never_retried(approved, caplog):
    rig = approved
    rig.raises = TimeoutError()

    rig.send(cmd_msg(value=1))
    await rig.settle()
    await rig.tick()

    assert rig.calls == [(RAW, "write", 1)]                 # exactly one attempt
    [res] = results(caplog)
    assert "ok=False" in res and "unknown" in res


async def test_a_driver_that_says_not_ok_is_not_retried(approved, caplog):
    rig = approved
    rig.raises = RuntimeError("PLC said no")

    rig.send(cmd_msg(value=1))
    await rig.settle()
    await rig.tick()

    assert len(rig.calls) == 1
    [res] = results(caplog)
    assert "ok=False" in res and "status='error'" in res


async def test_an_unexpected_exception_is_logged_and_the_next_cmd_still_runs(approved, caplog,
                                                                             monkeypatch):
    rig = approved
    real = acm_down.execute_command
    state = {"n": 0}

    async def flaky(manager, command, **kw):
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("boom")
        return await real(manager, command, **kw)

    monkeypatch.setattr(acm_down, "execute_command", flaky)

    rig.send(cmd_msg(value=1))
    rig.send(cmd_msg(value=2))
    await rig.settle()

    assert rig.values() == [2]
    assert [r for r in down_records(caplog, logging.ERROR) if r.exc_info]


# ======================================================================
# 13. wiring
# ======================================================================
async def test_start_hub_hands_an_on_down_callback_to_the_factory():
    r = LinkRig()
    got = []
    r.link.on_down = got.append

    await r.link.tick()

    callback = r.factory.hub.kw["on_down"]
    callback(b'{"type":"auto_approve","on":true}')
    assert got == [b'{"type":"auto_approve","on":true}']
    await r.close()


async def test_a_down_from_a_stale_hub_generation_is_ignored():
    r = LinkRig()
    got = []
    r.link.on_down = got.append
    await r.link.tick()
    old = r.factory.hub.kw["on_down"]
    r.target = (CODE, URL2)
    await r.link.tick()                                    # the old hub is stopped, a new one built
    assert len(r.factory.hubs) == 2
    new = r.factory.hub.kw["on_down"]

    old(b"from the old hub")
    new(b"from the current hub")

    assert got == [b"from the current hub"]
    await r.close()


async def test_a_down_after_the_hub_was_stopped_is_ignored():
    r = LinkRig()
    got = []
    r.link.on_down = got.append
    await r.link.tick()
    callback = r.factory.hub.kw["on_down"]
    await r.link.stop()

    callback(b"late")

    assert got == []


async def test_an_exception_from_on_down_is_logged_not_raised(caplog):
    r = LinkRig()

    def boom(payload):
        raise RuntimeError("handler bug")

    r.link.on_down = boom
    await r.link.tick()
    callback = r.factory.hub.kw["on_down"]

    callback(b"x")                                          # must not raise

    assert [rec for rec in caplog.records if rec.name == "edge.acm.hublink"
            and rec.levelno == logging.ERROR and "_down" in rec.getMessage()]
    await r.close()


async def test_a_down_message_travels_from_the_real_hub_through_the_link_to_acm_down(approved):
    rig = approved
    client = FakeClient()

    def real_hub(code, key, url, loop=None, **kw):
        return AcmHub(code, key, url, loop, client_factory=lambda **k: client.build(**k), **kw)

    link = HubLink(lambda: (CODE, URL), lambda: KEY, StubNodes(), hub_factory=real_hub)
    link.on_down = rig.down.handle
    await link.tick()
    try:
        wait_for(lambda: "connect" in client.names(), what="connect()")
        client.on_message(client, None, _msg(json.dumps({"type": "auto_approve", "on": True}).encode()))
        client.on_message(client, None, _msg(json.dumps(cmd_msg(value=6)).encode()))
        for _ in range(1000):                               # the hub hops to the loop thread
            if rig.nodes.auto_approve is True and rig.calls:
                break
            await asyncio.sleep(0.005)
        await rig.settle()

        assert rig.nodes.auto_approve is True
        assert rig.calls == [(RAW, "write", 6)]
    finally:
        await link.stop()


async def test_acm_uplink_attach_wires_on_down_and_stop_stops_down_before_the_hub(tmp_path):
    order = []

    class FakeDown:
        def handle(self, payload):
            order.append(("handle", payload))

        async def stop(self):
            order.append("down.stop")

    up = AcmUplink(Store(tmp_path / "u.db"))
    default = up.link.on_down
    up.attach()
    assert up.link.on_down == default                       # nothing attached: untouched
    fake = FakeDown()
    up.attach(down=fake)
    assert up.link.on_down == fake.handle
    up.link.on_down(b"x")
    assert order == [("handle", b"x")]
    order.clear()
    real_stop = up.link.stop

    async def link_stop():
        order.append("link.stop")
        await real_stop()

    up.link.stop = link_stop

    await up.stop()

    assert order == ["down.stop", "link.stop"]


@pytest.fixture
def idle_enrol(monkeypatch):
    """`AcmUplink.start()` without the real enrolment loop (same stand-in as test_acm_enrol.py)."""
    async def idle(self):
        await self._stopping.wait()

    monkeypatch.setattr(AcmUplink, "_enrol_loop", idle)


async def test_acm_uplink_start_reopens_the_down_and_stop_closes_it(tmp_path, monkeypatch,
                                                                    idle_enrol):
    calls = []

    class FakeDown:
        def handle(self, payload):
            pass

        def start(self):
            calls.append("down.start")

        async def stop(self):
            calls.append("down.stop")

    monkeypatch.setattr(settings, "acm_url", "https://odoo.test")
    up = AcmUplink(Store(tmp_path / "s.db"),
                   client_factory=lambda: AcmClient(
                       transport=httpx.MockTransport(lambda request: httpx.Response(503))))
    up.attach(down=FakeDown())

    await up.start()
    try:
        assert calls == ["down.start"]
    finally:
        await up.stop()

    assert calls == ["down.start", "down.stop"]


async def test_a_real_acm_down_stopped_by_the_uplink_takes_commands_again_after_its_start(
        approved, tmp_path, monkeypatch, idle_enrol):
    rig = approved
    monkeypatch.setattr(settings, "acm_url", "https://odoo.test")
    up = AcmUplink(Store(tmp_path / "s2.db"),
                   client_factory=lambda: AcmClient(
                       transport=httpx.MockTransport(lambda request: httpx.Response(503))))
    up.attach(down=rig.down)

    await up.start()
    await up.stop()
    rig.send(cmd_msg(value=1))
    assert rig.calls == []                                 # closed by the stop

    await up.start()                                       # a restart of the uplink reopens it
    try:
        rig.send(cmd_msg(value=2))
        await rig.settle()
    finally:
        await up.stop()

    assert rig.calls == [(RAW, "write", 2)]


async def test_an_uplink_start_without_an_acm_url_does_not_reopen_the_down(
        approved, tmp_path, monkeypatch, idle_enrol, caplog):
    rig = approved
    monkeypatch.setattr(settings, "acm_url", "https://odoo.test")
    up = AcmUplink(Store(tmp_path / "s3.db"),
                   client_factory=lambda: AcmClient(
                       transport=httpx.MockTransport(lambda request: httpx.Response(503))))
    up.attach(down=rig.down)
    await up.start()
    await up.stop()                                        # closes the down

    monkeypatch.setattr(settings, "acm_url", "")
    await up.start()                                       # early return: no connection at all
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.calls == []
    assert "denied (edge đang dừng)" in audits(caplog)[-1]


async def test_an_uplink_start_whose_identity_fails_does_not_reopen_the_down(
        approved, tmp_path, monkeypatch, idle_enrol, caplog):
    rig = approved
    monkeypatch.setattr(settings, "acm_url", "https://odoo.test")

    def ok_client():
        return AcmClient(transport=httpx.MockTransport(lambda request: httpx.Response(503)))

    def boom():
        raise RuntimeError("no client")

    factory = [ok_client]
    up = AcmUplink(Store(tmp_path / "s4.db"), client_factory=lambda: factory[0]())
    up.attach(down=rig.down)
    await up.start()
    await up.stop()                                        # closes the down

    factory[0] = boom
    await up.start()                                       # early return after the logged failure
    rig.send(cmd_msg(value=1))
    await rig.settle()

    assert rig.calls == []
    assert "denied (edge đang dừng)" in audits(caplog)[-1]


async def test_the_agent_with_the_acm_profile_has_an_acm_down_attached(tmp_path, monkeypatch):
    agent, _, _ = _make_agent(tmp_path, "acm", monkeypatch)
    try:
        down = agent.acm._down
        assert isinstance(down, AcmDown)
        assert agent.acm.link.on_down == down.handle
        assert down._nodes is agent.acm.nodes
        assert down._manager is agent.manager
        assert down._config is agent.acm_config
    finally:
        await agent.odoo.aclose()


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_the_other_profiles_have_no_acm_down(tmp_path, monkeypatch, profile):
    agent, _, _ = _make_agent(tmp_path, profile, monkeypatch)
    try:
        assert agent.acm is None
        assert not [v for v in vars(agent).values() if isinstance(v, AcmDown)]
    finally:
        await agent.odoo.aclose()


# ======================================================================
# 14. drivers_only
# ======================================================================
async def test_execute_command_is_called_with_drivers_only_true(approved, monkeypatch):
    rig = approved
    seen = []
    real = acm_down.execute_command

    async def spy(*args, **kwargs):
        seen.append((args, kwargs))
        return await real(*args, **kwargs)

    monkeypatch.setattr(acm_down, "execute_command", spy)

    rig.send(cmd_msg(value=3))
    await rig.settle()

    [(args, kwargs)] = seen
    assert kwargs == {"drivers_only": True}
    manager, command = args
    assert manager is rig.manager
    assert (command.serial, command.ch, command.cmd, command.value) == (SERIAL, RAW, "write", 3)
    assert rig.calls == [(RAW, "write", 3)]


def test_every_execute_command_call_in_acm_down_passes_drivers_only_true():
    tree = ast.parse(inspect.getsource(acm_down))
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, "id", getattr(n.func, "attr", None)) == "execute_command"]

    assert len(calls) == 1
    for call in calls:
        flags = [k for k in call.keywords if k.arg == "drivers_only"]
        assert len(flags) == 1 and isinstance(flags[0].value, ast.Constant)
        assert flags[0].value.value is True
        assert len(call.args) == 2                          # (manager, command): no positional flag
