# -*- coding: utf-8 -*-
"""Regression tests for the non-regular-path guard of `AcmConfigWatcher.poll_once`
(acm sources file, plan acm-edge-upgrade follow-up).

Bug: `EDGE_ACM_SOURCES_FILE` is operator text on /setup and is not validated when saved. Pointing it
at a FIFO made `load_file` -> `open(path, "rb")` block FOREVER on the asyncio loop (a FIFO with no
writer never opens), freezing the whole edge. `os.stat` does not block, so `poll_once` now refuses
anything that is not `S_ISREG` right after the stat: state `error`, previous config kept, and
`open()` is never reached.

Hang safety: a blocking `open()` cannot be interrupted by `asyncio.wait_for` (it blocks the loop
thread itself) and pytest-timeout is not installed. So
  - every test that touches a non-regular path runs with a spy on the `open` name of `acm_config`
    that RECORDS the call and refuses non-regular paths with OSError - a regression is a failed
    assertion, never a hang;
  - the one test that lets the REAL `open()` run (`test_a_fifo_at_boot_never_hangs_the_real_loop`)
    runs the whole scenario on a worker thread with its own loop and joins it with a deadline; on a
    timeout it releases the blocked reader through the FIFO, then fails.
FIFOs live only under tmp_path. No real device, socket or .env is touched."""
import asyncio
import builtins
import errno
import json
import logging
import os
import stat
import threading
from pathlib import Path

import pytest

import edge_collector.acm_config as acm_config
from edge_collector.acm_config import AcmConfigWatcher

# Reuse the rig / builders of the main acm_config test module (fixtures must be imported by name
# so pytest registers them in THIS module; `_pin_settings` is autouse and keeps the real .env out).
from test_acm_config import (  # noqa: F401  (fixtures used by name)
    LOGGER, MARKER, Rig, StubManager, _pin_settings, acm_app, anyio_backend, doc, errors, good,
    make_agent, rig, src, wait_loaded)

pytestmark = [pytest.mark.anyio,
              pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="POSIX FIFOs (os.mkfifo, /dev/null)")]

NOT_REGULAR_TEXT = "file thường"
STATUS_KEYS = {"state", "error", "sources", "rev", "last_ok_ts"}


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------
class OpenSpy:
    """Records every `open()` / `load_file()` the watcher attempts. The fake `open` never lets a
    non-regular path through (raises OSError instead of blocking), so a regression cannot hang."""

    def __init__(self):
        self.opened = []
        self.loaded = []


@pytest.fixture
def spy(monkeypatch):
    s = OpenSpy()
    real_open = builtins.open
    real_load = acm_config.load_file

    def fake_open(file, *a, **kw):
        s.opened.append(str(file))
        if not stat.S_ISREG(os.stat(file).st_mode):
            raise OSError(errno.EIO, "spy: refusing to open a non-regular path")
        return real_open(file, *a, **kw)

    def fake_load(path):
        s.loaded.append(str(path))
        return real_load(path)

    # module-level name `open` shadows the builtin ONLY inside acm_config
    monkeypatch.setattr(acm_config, "open", fake_open, raising=False)
    monkeypatch.setattr(acm_config, "load_file", fake_load)
    return s


def mk_fifo(path: Path):
    os.mkfifo(path)


def mk_dir(path: Path):
    path.mkdir()
    (path / MARKER).write_text("inner file that must never be listed or read")


def mk_symlink_to_dir(path: Path):
    target = path.parent / "real_dir"
    mk_dir(target)
    os.symlink(target, path)


def mk_symlink_to_fifo(path: Path):
    target = path.parent / "real_fifo"
    os.mkfifo(target)
    os.symlink(target, path)


NON_REGULAR = [
    pytest.param(mk_fifo, id="fifo"),
    pytest.param(mk_dir, id="directory"),
    pytest.param(mk_symlink_to_dir, id="symlink_to_directory"),
    pytest.param(mk_symlink_to_fifo, id="symlink_to_fifo"),
]


def remove(path: Path):
    """Remove whatever mk_* created at `path` (leaves the symlink targets alone: harmless)."""
    if path.is_symlink() or not path.is_dir():
        path.unlink()
    else:
        for child in path.iterdir():
            child.unlink()
        path.rmdir()


def replace_with(rig_, maker):
    rig_.path.unlink()
    maker(rig_.path)


def run_bounded(coro_factory, release_fifo: Path, timeout=6.0):
    """Run `coro_factory()` on a daemon thread with its own event loop and join with a deadline.
    If it does not finish (the loop is stuck in a blocking open()), unblock the reader by opening
    the FIFO read-write (never blocks on Linux), then fail the calling test."""
    box = {}

    def target():
        try:
            box["result"] = asyncio.run(coro_factory())
        except BaseException as e:                                  # noqa: BLE001
            box["error"] = e

    t = threading.Thread(target=target, daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        fd = os.open(str(release_fifo), os.O_RDWR | os.O_NONBLOCK)  # releases a blocked reader
        os.close(fd)
        t.join(3)
        pytest.fail("the watcher hung on a FIFO: the event loop was stuck in a blocking open()")
    if "error" in box:
        raise box["error"]
    return box["result"]


# ======================================================================
# (1) a FIFO at the path
# ======================================================================
async def test_a_fifo_at_boot_never_hangs_the_real_loop(tmp_path):
    # NO spy here: the real open() is what blocks forever without the guard.
    fifo = tmp_path / "acm_sources.json"
    mk_fifo(fifo)

    async def scenario():
        r = Rig(tmp_path)
        try:
            await r.w.start()
            await wait_loaded(r.w, timeout=3.0)
            first = r.w.status()
            current = r.w.current
            await asyncio.wait_for(r.w.poll_once(), 2)               # a later tick finishes too
            await asyncio.wait_for(r.w.reload_now(), 2)              # and so does the /ops path
            return first, current, r.w.status()
        finally:
            await asyncio.wait_for(r.close(), 3)

    first, current, last = run_bounded(scenario, fifo)

    assert first["state"] == "error" and NOT_REGULAR_TEXT in first["error"]
    assert current is None
    assert last["state"] == "error" and last["sources"] == 0


async def test_a_fifo_at_first_boot_is_an_error_with_no_config_and_is_never_opened(rig, spy):
    mk_fifo(rig.path)

    await asyncio.wait_for(rig.boot(), 5)

    st = rig.w.status()
    assert st["state"] == "error"
    assert NOT_REGULAR_TEXT in st["error"] and rig.path.name in st["error"]
    assert rig.w.current is None
    assert st["sources"] == 0 and st["rev"] == "" and st["last_ok_ts"] == 0.0
    assert rig.mgr.status_rows() == []                              # no driver was started
    assert spy.opened == [] and spy.loaded == []                    # the file was NEVER opened


async def test_poll_once_on_a_fifo_returns_promptly_and_never_opens_it(rig, spy):
    mk_fifo(rig.path)

    await asyncio.wait_for(rig.w.poll_once(force=True), 2)
    await asyncio.wait_for(rig.w.poll_once(), 2)

    assert rig.w.status()["state"] == "error"
    assert spy.opened == [] and spy.loaded == []


async def test_a_character_device_is_refused_too(rig, spy):
    rig.path = Path("/dev/null")                                    # exists, S_ISCHR, never opened

    await asyncio.wait_for(rig.w.poll_once(force=True), 2)

    st = rig.w.status()
    assert st["state"] == "error" and NOT_REGULAR_TEXT in st["error"]
    assert rig.w.current is None and spy.opened == [] and spy.loaded == []


# ======================================================================
# (2) a good config is KEPT when the file is replaced by a non-regular path
# ======================================================================
@pytest.mark.parametrize("maker", NON_REGULAR)
async def test_a_good_config_is_kept_when_the_file_becomes_non_regular_and_the_watcher_recovers(
        rig, spy, caplog, maker):
    rig.write(good())
    await rig.boot()
    a0, b0, cur = rig.driver("a"), rig.driver("b"), rig.w.current
    old_rev = cur.rev
    rig.clock.now = 2000.0
    spy.opened.clear()
    spy.loaded.clear()
    caplog.clear()

    replace_with(rig, maker)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await asyncio.wait_for(rig.w.poll_once(), 2)

    st = rig.w.status()
    assert st["state"] == "error" and NOT_REGULAR_TEXT in st["error"]
    assert rig.w.current is cur                                     # same object: untouched
    assert st["sources"] == 2 and st["rev"] == old_rev
    assert st["last_ok_ts"] == 1000.0                               # not bumped by the failure
    assert rig.driver("a") is a0 and rig.driver("b") is b0
    assert a0._task is not None and not a0._task.done()             # drivers keep running
    assert b0._task is not None and not b0._task.done()
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert rig.mgr.config_rev == old_rev
    assert spy.opened == [] and spy.loaded == []
    logged = errors(caplog)
    assert len(logged) == 1 and "GIỮ cấu hình cũ" in logged[0].getMessage()

    # back to a regular file with the SAME bytes AND the same mtime/size as the original: the
    # stamp must have been overwritten by the problem, or the watcher would think "unchanged"
    remove(rig.path)
    rig.write(good(), same_stamp=True)
    rig.clock.now = 3000.0
    await asyncio.wait_for(rig.w.poll_once(), 2)

    st = rig.w.status()
    assert st["state"] == "ok" and st["error"] == "" and st["last_ok_ts"] == 3000.0
    assert rig.driver("a") is a0 and rig.driver("b") is b0          # nothing was restarted


async def test_a_fifo_at_first_boot_then_a_good_regular_file_recovers_to_ok(rig, spy):
    mk_fifo(rig.path)
    await asyncio.wait_for(rig.boot(), 5)
    assert rig.w.status()["state"] == "error" and rig.w.current is None
    assert NOT_REGULAR_TEXT in rig.w.status()["error"] and spy.opened == []   # the guard, not the spy's OSError

    remove(rig.path)
    rig.write(good())
    await asyncio.wait_for(rig.w.poll_once(), 2)

    st = rig.w.status()
    assert st["state"] == "ok" and st["sources"] == 2 and st["error"] == ""
    assert rig.driver("a") is not None and rig.driver("b") is not None


# ======================================================================
# (3) directory / symlinks behave the same (error, never opened)
# ======================================================================
@pytest.mark.parametrize("maker", NON_REGULAR)
async def test_every_non_regular_kind_is_an_error_and_is_never_opened(rig, spy, maker):
    maker(rig.path)

    await asyncio.wait_for(rig.boot(), 5)
    await asyncio.wait_for(rig.w.poll_once(), 2)

    st = rig.w.status()
    assert st["state"] == "error" and NOT_REGULAR_TEXT in st["error"]
    assert rig.w.current is None and spy.opened == [] and spy.loaded == []


async def test_a_dangling_symlink_is_still_just_missing_and_never_opened(rig, spy):
    os.symlink(rig.path.parent / "no_such_target", rig.path)

    await asyncio.wait_for(rig.w.poll_once(force=True), 2)

    assert rig.w.status()["state"] == "missing" and spy.opened == []


# ======================================================================
# (4) symlinks to a regular file still load (os.stat follows symlinks)
# ======================================================================
async def test_a_symlink_to_a_regular_file_still_loads_and_follows_the_target(rig, spy):
    target = rig.path.parent / "real_sources.json"
    target.write_text(json.dumps(good()))
    os.utime(target, ns=(1_700_000_000_000_000_000,) * 2)
    os.symlink(target, rig.path)

    await rig.boot()

    st = rig.w.status()
    assert st["state"] == "ok" and st["sources"] == 2
    assert rig.driver("a") is not None and len(spy.loaded) == 1
    a0 = rig.driver("a")

    changed = good()
    changed["sources"][0]["channels"].append({"code": "extra"})
    target.write_text(json.dumps(changed))
    os.utime(target, ns=(1_700_000_001_000_000_000,) * 2)           # only the TARGET changes
    await rig.w.poll_once()

    assert rig.driver("a") is not a0 and rig.w.status()["state"] == "ok"


async def test_a_symlink_to_a_fifo_is_refused_and_the_good_config_survives(rig, spy):
    rig.write(good())
    await rig.boot()
    a0 = rig.driver("a")

    replace_with(rig, mk_symlink_to_fifo)
    spy.opened.clear()
    await asyncio.wait_for(rig.w.poll_once(), 2)

    assert rig.w.status()["state"] == "error" and NOT_REGULAR_TEXT in rig.w.status()["error"]
    assert rig.driver("a") is a0 and spy.opened == []


# ======================================================================
# (5) logged once for repeated polls of the same non-regular path
# ======================================================================
async def test_a_non_regular_path_is_logged_once_not_every_poll(rig, spy, caplog):
    mk_fifo(rig.path)
    caplog.clear()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await asyncio.wait_for(rig.boot(), 5)
        for _ in range(6):
            await asyncio.wait_for(rig.w.poll_once(), 2)
    first = errors(caplog)

    remove(rig.path)
    rig.write("{ not json")                                         # a different problem: new log
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.w.poll_once()

    assert len(first) == 1 and NOT_REGULAR_TEXT in first[0].getMessage()
    assert len(errors(caplog)) == 2
    assert spy.opened == [str(rig.path)]                            # only the regular broken json


# ======================================================================
# (6) the /ops reload path
# ======================================================================
async def test_reload_now_with_a_fifo_returns_promptly_with_state_error(rig, spy):
    rig.write(good())
    await rig.boot()
    cur = rig.w.current
    replace_with(rig, mk_fifo)
    spy.opened.clear()
    spy.loaded.clear()

    status = await asyncio.wait_for(rig.w.reload_now(), 2)

    assert status["state"] == "error" and NOT_REGULAR_TEXT in status["error"]
    assert status["sources"] == 2 and rig.w.current is cur
    assert spy.opened == [] and spy.loaded == []


async def test_post_ops_acm_reload_with_a_fifo_is_ok_false_and_never_opens_it(
        make_agent, tmp_path, spy):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    mk_fifo(path)

    r = client.post("/ops/acm/reload")

    body = r.json()
    assert r.status_code == 200 and body["ok"] is False
    assert body["config"]["state"] == "error" and NOT_REGULAR_TEXT in body["config"]["error"]
    assert stub.applied == [] and spy.opened == []
    await agent.odoo.aclose()


# ======================================================================
# (7) status() contract unchanged, error text leaks nothing
# ======================================================================
@pytest.mark.parametrize("maker", NON_REGULAR)
async def test_status_keys_are_unchanged_and_the_error_carries_no_file_content(
        rig, spy, tmp_path, maker):
    maker(rig.path)

    await asyncio.wait_for(rig.w.poll_once(force=True), 2)

    st = rig.w.status()
    assert set(st) == STATUS_KEYS
    assert st["error"] == "đường dẫn không phải file thường: %s" % rig.path.name
    assert MARKER not in st["error"] and str(tmp_path) not in st["error"]
    assert st["state"] == "error" and st["sources"] == 0 and st["rev"] == ""


async def test_the_status_keys_are_the_same_after_a_non_regular_error_with_a_loaded_config(rig, spy):
    rig.write(good())
    await rig.boot()
    before = set(rig.w.status())

    replace_with(rig, mk_dir)
    await asyncio.wait_for(rig.w.poll_once(), 2)

    assert set(rig.w.status()) == before == STATUS_KEYS
