# -*- coding: utf-8 -*-
"""Tests for the local acm sources file (plan acm-edge-upgrade, step 9): `acm_config.py`
(validator parse_sources/load_file, AcmConfigWatcher, default_path) and its wiring in
`EdgeAgent` (scheduler.py) and /ops (`acm.config` in /ops/api/state, POST /ops/acm/reload).

Layers:
  1. validation table (pure, no I/O except the size / encoding cases through load_file);
  2. the built cfg (the exact dict SourceManager.apply_config eats) and the per-source config_rev;
  3. the watcher with a REAL SourceManager and `sim` sources (never any other driver kind);
  4. HTTP: /ops/acm/reload + /ops/api/state, EdgeAgent wiring. Here the watcher gets a recording
     stub manager: TestClient runs every request on its own short-lived event loop, so a real sim
     driver started inside a request would be orphaned.

No real socket is opened (tests/conftest.py guard); no real device; the real .env is never read
(settings.acm_sources_file is pinned to "" in an autouse fixture)."""
import asyncio
import base64
import copy
import json
import logging
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import edge_collector.acm_config as acm_config
from edge_collector.acm_config import (
    MAX_FILE_BYTES, MAX_POLL_MS, AcmConfig, AcmConfigWatcher, ConfigError, default_path,
    load_file, parse_sources)
from edge_collector.app import create_app
from edge_collector.config import settings
from edge_collector.drivers.sim import SimDriver
from edge_collector.manager import SourceManager

from test_smt_uplink import _make_agent

pytestmark = pytest.mark.anyio

ROOT = Path(__file__).resolve().parent.parent
EXAMPLE = ROOT / "docs" / "acm_sources.example.json"
LOGGER = "edge.acm_config"
MARKER = "hunter2-marker"          # a secret-looking value that must never be echoed back


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _pin_settings(monkeypatch, tmp_path):
    # conftest restores `settings` after each test; the real .env may set the file path.
    monkeypatch.setattr(settings, "acm_sources_file", "")
    monkeypatch.setattr(settings, "setup_token", "")
    monkeypatch.setattr(settings, "setup_allowed_hosts", "")
    monkeypatch.setattr(settings, "state_dir", tmp_path)


# ----------------------------------------------------------------------
# builders
# ----------------------------------------------------------------------
def src(code="s1", **kw):
    out = {"code": code, "kind": "sim", "channels": [{"code": "c1", "kind": "measure"}]}
    out.update(kw)
    return out


def doc(*sources, **top):
    out = {"sources": list(sources)}
    out.update(top)
    return out


def parse(obj):
    return parse_sources(obj if isinstance(obj, str) else json.dumps(obj))


def without(d, key):
    d = copy.deepcopy(d)
    del d[key]
    return d


def with_channel(source, **ch):
    source = copy.deepcopy(source)
    source["channels"] = [dict(source["channels"][0], **ch)] + source["channels"][1:]
    return source


# ======================================================================
# 1. validation
# ======================================================================
def test_the_shipped_example_file_is_valid():
    cfg = load_file(EXAMPLE)

    assert isinstance(cfg, AcmConfig)
    assert [s["code"] for s in cfg.cfg["sources"]] == ["demo_sim", "plc_line1"]
    # serial defaults to the code; an explicit serial wins
    assert [d["serial"] for d in cfg.cfg["devices"]] == ["SIM-01", "plc_line1"]


def test_a_minimal_source_is_valid():
    assert parse(doc(src())).n_sources == 1
    assert parse(doc(src(), profiles=[])).n_sources == 1       # profiles stay optional


def deep(depth):
    return '{"sources":[%s]}' % ('{"code":"s1","kind":"sim","channels":[{"code":"c1"}],"points":'
                                 + "[" * depth + "]" * depth + "}")


NAN_SRC = '{"sources":[{"code":"s1","kind":"sim","channels":[{"code":"c1"}],%s}]}'

REJECTED = [
    # --- root shape -----------------------------------------------------
    ("root_list", "[]", "gốc"),
    ("root_scalar", "3", "gốc"),
    ("empty_text", "", "JSON"),
    ("truncated_json", '{"sources": [', "JSON"),
    ("unknown_top_key", json.dumps({"sources": [], "extra": 1}), "extra"),
    ("sources_not_list", json.dumps({"sources": {"code": "x"}}), "sources"),
    ("sources_null", '{"sources": null}', "sources"),
    # a scalar `sources` must be a ConfigError, never a TypeError out of len()/enumerate()
    ("sources_int", '{"sources": 5}', "sources"),
    ("sources_bool", '{"sources": true}', "sources"),
    ("sources_string", '{"sources": "x"}', "sources"),
    ("sources_empty_object", '{"sources": {}}', "sources"),
    # `sources` must exist and hold at least one source: `{}` / a truncated file must never be
    # able to stop every driver through apply_config
    ("sources_missing_empty_object", "{}", "sources"),
    ("sources_missing_only_profiles", json.dumps({"profiles": []}), "sources"),
    ("sources_empty_list", json.dumps({"sources": []}), "sources"),
    ("sources_empty_list_with_profiles",
     json.dumps({"sources": [], "profiles": [{"code": "p"}]}), "sources"),
    ("profiles_not_list", json.dumps(doc(src(), profiles="x")), "profiles"),
    ("profiles_dict", json.dumps(doc(src(), profiles={"code": "p"})), "profiles"),
    ("profile_without_code", json.dumps(doc(src(), profiles=[{"name": "x"}])), "profiles"),
    ("profile_code_not_string", json.dumps(doc(src(), profiles=[{"code": 5}])), "profiles"),
    ("profile_not_object", json.dumps(doc(src(), profiles=["p"])), "profiles"),
    ("profile_code_duplicate",
     json.dumps(doc(src(), profiles=[{"code": "p", "a": 1}, {"code": "p", "a": 2}])), "trùng"),
    # --- serial sources need a profile that exists in profiles[] -----------------------
    ("serial_source_without_profile",
     json.dumps(doc(src(kind="serial"), profiles=[{"code": "p"}])), "profile"),
    ("serial_source_no_profiles_at_all", json.dumps(doc(src(kind="serial"))), "profile"),
    ("serial_source_dangling_profile",
     json.dumps(doc(src(kind="serial", profile="nope"), profiles=[{"code": "p"}])), "profile"),
    ("serial_source_profile_not_string",
     json.dumps(doc(src(kind="serial", profile=5), profiles=[{"code": 5}])), "profiles"),
    ("serial_source_profile_int",
     json.dumps(doc(src(kind="serial", profile=5), profiles=[{"code": "p"}])), "profile"),
    ("serial_source_profile_list",
     json.dumps(doc(src(kind="serial", profile=["p"]), profiles=[{"code": "p"}])), "profile"),
    ("serial_source_profile_null",
     json.dumps(doc(src(kind="serial", profile=None), profiles=[{"code": "p"}])), "profile"),
    ("serial_source_profile_dict",
     json.dumps(doc(src(kind="serial", profile={"code": "p"}), profiles=[{"code": "p"}])), "profile"),
    # --- a trailing newline is not part of a name ($ would let it through, \Z does not) --------
    ("code_trailing_newline", json.dumps(doc(src("a\n"))), "code"),
    ("serial_trailing_newline", json.dumps(doc(src("a", serial="S1\n"))), "serial"),
    ("channel_code_trailing_newline", json.dumps(doc(src(channels=[{"code": "c1\n"}]))), "code"),
    ("serial_profile_trailing_newline_is_dangling",
     json.dumps(doc(src(kind="serial", profile="p\n"), profiles=[{"code": "p"}])), "profile"),
    # --- unhashable kinds must be ConfigError, not TypeError ----------------------------
    ("kind_list", json.dumps(doc(src(kind=["sim"]))), "kind"),
    ("kind_dict", json.dumps(doc(src(kind={"a": 1}))), "kind"),
    ("kind_int", json.dumps(doc(src(kind=1))), "kind"),
    ("channel_kind_list", json.dumps(doc(src(channels=[{"code": "c1", "kind": ["measure"]}]))), "kind"),
    ("channel_kind_dict", json.dumps(doc(src(channels=[{"code": "c1", "kind": {"a": 1}}]))), "kind"),
    ("channel_kind_int", json.dumps(doc(src(channels=[{"code": "c1", "kind": 1}]))), "kind"),
    ("too_many_sources",
     json.dumps(doc(*[src("s%d" % i) for i in range(acm_config.MAX_SOURCES + 1)])), "nguồn"),
    # --- source code / kind / serial --------------------------------------
    ("source_not_object", json.dumps({"sources": ["s1"]}), "sources[0]"),
    ("code_missing", json.dumps(doc(without(src(), "code"))), "code"),
    ("code_empty", json.dumps(doc(src(""))), "code"),
    ("code_not_string", json.dumps(doc(src(5))), "code"),
    ("code_null", json.dumps(doc(src(None))), "code"),
    ("code_leading_dash", json.dumps(doc(src("-x"))), "code"),
    ("code_space", json.dumps(doc(src("a b"))), "code"),
    ("code_slash", json.dumps(doc(src("../x"))), "code"),
    ("code_too_long", json.dumps(doc(src("a" * 65))), "code"),
    ("code_duplicate", json.dumps(doc(src("dup"), src("dup", serial="other"))), "trùng"),
    ("kind_missing", json.dumps(doc(without(src(), "kind"))), "kind"),
    ("kind_unknown", json.dumps(doc(src(kind="bogus"))), "kind"),
    ("kind_edge", json.dumps(doc(src(kind="edge"))), "kind"),
    ("kind_http_node", json.dumps(doc(src(kind="http_node"))), "kind"),
    ("kind_wrong_case", json.dumps(doc(src(kind="SIM"))), "kind"),
    ("serial_bad_chars", json.dumps(doc(src(serial="bad serial"))), "serial"),
    ("serial_not_string", json.dumps(doc(src(serial=7))), "serial"),
    ("serial_empty", json.dumps(doc(src(serial=""))), "serial"),
    ("serial_duplicate_explicit",
     json.dumps(doc(src("a", serial="X1"), src("b", serial="X1"))), "serial"),
    # a source's serial equal to ANOTHER source's code (the serial defaults to the code)
    ("serial_equals_earlier_code", json.dumps(doc(src("a"), src("b", serial="a"))), "serial"),
    ("serial_equals_later_code", json.dumps(doc(src("b", serial="a"), src("a"))), "serial"),
    ("explicit_serial_equals_own_code_of_other_default",
     json.dumps(doc(src("a", serial="z"), src("z"))), "serial"),
    # --- poll_ms --------------------------------------------------------------
    ("poll_zero", json.dumps(doc(src(poll_ms=0))), "poll_ms"),
    ("poll_negative", json.dumps(doc(src(poll_ms=-1))), "poll_ms"),
    ("poll_negative_float", json.dumps(doc(src(poll_ms=-0.5))), "poll_ms"),
    ("poll_true", json.dumps(doc(src(poll_ms=True))), "poll_ms"),
    ("poll_false", json.dumps(doc(src(poll_ms=False))), "poll_ms"),
    ("poll_string", json.dumps(doc(src(poll_ms="1000"))), "poll_ms"),
    ("poll_null", json.dumps(doc(src(poll_ms=None))), "poll_ms"),
    ("poll_list", json.dumps(doc(src(poll_ms=[1000]))), "poll_ms"),
    ("poll_huge", json.dumps(doc(src(poll_ms=MAX_POLL_MS + 1))), "poll_ms"),
    ("poll_1e999", '{"sources":[{"code":"s1","kind":"sim","poll_ms":1e999,'
                   '"channels":[{"code":"c1"}]}]}', "không hữu hạn"),
    ("channel_poll_zero", json.dumps(doc(with_channel(src(), poll_ms=0))), "poll_ms"),
    ("channel_poll_bool", json.dumps(doc(with_channel(src(), poll_ms=True))), "poll_ms"),
    ("channel_poll_huge", json.dumps(doc(with_channel(src(), poll_ms=MAX_POLL_MS + 1))), "poll_ms"),
    # --- channels --------------------------------------------------------------
    ("channels_missing", json.dumps(doc(without(src(), "channels"))), "channels"),
    ("channels_empty", json.dumps(doc(src(channels=[]))), "channels"),
    ("channels_not_list", json.dumps(doc(src(channels={"code": "c1"}))), "channels"),
    ("channels_null", json.dumps(doc(src(channels=None))), "channels"),
    ("channels_too_many", json.dumps(doc(src(channels=[
        {"code": "c%d" % i} for i in range(acm_config.MAX_CHANNELS_PER_SOURCE + 1)]))), "kênh"),
    ("channel_not_object", json.dumps(doc(src(channels=["c1"]))), "channels[0]"),
    ("channel_code_missing", json.dumps(doc(src(channels=[{"kind": "measure"}]))), "code"),
    ("channel_code_bad", json.dumps(doc(src(channels=[{"code": "a b"}]))), "code"),
    ("channel_code_not_string", json.dumps(doc(src(channels=[{"code": 3}]))), "code"),
    ("channel_duplicate", json.dumps(doc(src(channels=[{"code": "c1"}, {"code": "c1"}]))), "trùng"),
    ("channel_kind_bad", json.dumps(doc(src(channels=[{"code": "c1", "kind": "bogus"}]))), "kind"),
    ("channel_kind_wrong_case",
     json.dumps(doc(src(channels=[{"code": "c1", "kind": "Measure"}]))), "kind"),
    ("channel_kind_null", json.dumps(doc(src(channels=[{"code": "c1", "kind": None}]))), "kind"),
    # --- remote_write_channels -----------------------------------------------------
    ("rw_not_list", json.dumps(doc(src(remote_write_channels="c1"))), "remote_write_channels"),
    ("rw_dict", json.dumps(doc(src(remote_write_channels={"c1": True}))), "remote_write_channels"),
    ("rw_null", json.dumps(doc(src(remote_write_channels=None))), "remote_write_channels"),
    ("rw_duplicates", json.dumps(doc(src(remote_write_channels=["c1", "c1"]))),
     "remote_write_channels"),
    ("rw_entry_not_string", json.dumps(doc(src(remote_write_channels=[1]))),
     "remote_write_channels"),
    ("rw_entry_nested_list", json.dumps(doc(src(remote_write_channels=[["c1"]]))),
     "remote_write_channels"),
    ("rw_unknown_channel", json.dumps(doc(src(remote_write_channels=["nope"]))),
     "remote_write_channels"),
    # a channel of ANOTHER source is not a channel of this one
    ("rw_channel_of_other_source", json.dumps(doc(
        src("a", channels=[{"code": "only_a"}]),
        src("b", channels=[{"code": "only_b"}], remote_write_channels=["only_a"]))),
     "remote_write_channels"),
    # --- non-finite numbers / duplicate keys, anywhere ---------------------------------------
    ("nan_top_level_value", NAN_SRC % '"x":NaN', "không hữu hạn"),
    ("infinity", NAN_SRC % '"x":Infinity', "không hữu hạn"),
    ("neg_infinity", NAN_SRC % '"x":-Infinity', "không hữu hạn"),
    ("big_float_1e999", NAN_SRC % '"x":1e999', "không hữu hạn"),
    ("big_float_neg_1e999", NAN_SRC % '"x":-1e999', "không hữu hạn"),
    ("big_float_1E400", NAN_SRC % '"x":1E400', "không hữu hạn"),
    ("nan_in_points", NAN_SRC % '"points":[{"ch":"c1","reg":"1","scale":NaN}]', "không hữu hạn"),
    ("inf_in_points", NAN_SRC % '"points":[{"ch":"c1","scale":[1,[2,Infinity]]}]', "không hữu hạn"),
    ("1e999_in_nested_auth", NAN_SRC % '"auth":{"deep":{"deeper":{"n":1e999}}}', "không hữu hạn"),
    ("nan_in_channel", '{"sources":[{"code":"s1","kind":"sim","channels":[{"code":"c1","k":NaN}]}]}',
     "không hữu hạn"),
    ("nan_in_profiles", '{"sources":[],"profiles":[{"code":"p","x":NaN}]}', "không hữu hạn"),
    ("nan_in_unused_remote_write", NAN_SRC % '"remote_write_channels":[NaN]', "không hữu hạn"),
    ("duplicate_key_root", '{"sources":[],"sources":[]}', "lặp"),
    ("duplicate_key_source",
     '{"sources":[{"code":"a","code":"b","kind":"sim","channels":[{"code":"c1"}]}]}', "lặp"),
    ("duplicate_key_nested", NAN_SRC % '"auth":{"u":1,"u":2}', "lặp"),
    ("duplicate_key_in_points", NAN_SRC % '"points":[{"ch":"c1","ch":"c2"}]', "lặp"),
    ("duplicate_key_in_channel",
     '{"sources":[{"code":"s1","kind":"sim","channels":[{"code":"c1","kind":"event","kind":"measure"}]}]}',
     "lặp"),
    # --- parser limits -----------------------------------------------------------------
    ("nesting_too_deep_list", deep(100_000), "sâu"),
    ("nesting_too_deep_object",
     '{"sources":[{"code":"s1","kind":"sim","channels":[{"code":"c1"}],"x":'
     + '{"a":' * 100_000 + "1" + "}" * 100_000 + "}]}", "sâu"),
    ("integer_over_digit_limit", NAN_SRC % ('"x":' + "9" * 5000), "JSON"),
    ("bom_inside_text", "﻿" + json.dumps(doc(src())), "JSON"),
]


@pytest.mark.parametrize("text,fragment", [(t, f) for _, t, f in REJECTED],
                         ids=[i for i, _, _ in REJECTED])
def test_parse_sources_rejects(text, fragment):
    with pytest.raises(ConfigError) as exc:
        parse_sources(text)

    assert fragment in str(exc.value)


def test_every_rejected_text_is_rejected_by_the_file_loader_too(tmp_path):
    # same gate through load_file (utf-8-sig decode, size cap) - sample of every family
    for name, text, _ in REJECTED:
        if name in ("bom_inside_text", "nesting_too_deep_object", "nesting_too_deep_list"):
            continue                                        # BOM is stripped by load_file by design
        p = tmp_path / ("%s.json" % name)
        p.write_text(text, encoding="utf-8")
        with pytest.raises(ConfigError):
            load_file(p)


def test_load_file_strips_a_leading_utf8_bom(tmp_path):
    p = tmp_path / "bom.json"
    p.write_bytes(b"\xef\xbb\xbf" + json.dumps(doc(src())).encode("utf-8"))

    assert load_file(p).n_sources == 1


def test_load_file_rejects_non_utf8(tmp_path):
    p = tmp_path / "latin1.json"
    p.write_bytes(('{"sources":[{"code":"s1","kind":"sim","note":"café",'
                   '"channels":[{"code":"c1"}]}]}').encode("latin-1"))

    with pytest.raises(ConfigError) as exc:
        load_file(p)

    assert "UTF-8" in str(exc.value)


def test_load_file_rejects_a_file_bigger_than_max_file_bytes(tmp_path):
    body = json.dumps(doc(src(note="x" * (MAX_FILE_BYTES))))
    assert len(body.encode()) > MAX_FILE_BYTES
    p = tmp_path / "big.json"
    p.write_text(body, encoding="utf-8")

    with pytest.raises(ConfigError) as exc:
        load_file(p)

    assert str(MAX_FILE_BYTES) in str(exc.value)


def test_load_file_accepts_a_file_of_exactly_max_file_bytes(tmp_path):
    head = json.dumps(doc(src(note="")))
    pad = MAX_FILE_BYTES - len(head.encode())
    body = json.dumps(doc(src(note="x" * pad)))
    assert len(body.encode()) == MAX_FILE_BYTES
    p = tmp_path / "edge.json"
    p.write_text(body, encoding="utf-8")

    assert load_file(p).n_sources == 1


def test_load_file_reports_an_unreadable_path_as_config_error(tmp_path):
    with pytest.raises(ConfigError) as exc:
        load_file(tmp_path)                                  # a directory

    assert "đọc" in str(exc.value)


def test_load_file_lets_a_missing_file_through_as_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_file(tmp_path / "nope.json")


@pytest.mark.parametrize("depth", [900, 5000, 100_000])
def test_deeply_nested_json_never_escapes_as_anything_but_config_error(depth):
    try:
        parse_sources(deep(depth))
    except ConfigError:
        pass                                                # rejected: fine, and what we want
    # accepted (a depth the interpreter can handle) is fine too; any other exception fails the test


@pytest.mark.parametrize("poll", [1, 0.001, 1000, 2.5, MAX_POLL_MS])
def test_poll_ms_accepts_positive_numbers_up_to_the_maximum(poll):
    assert parse(doc(src(poll_ms=poll))).n_sources == 1
    assert parse(doc(with_channel(src(), poll_ms=poll))).n_sources == 1


def test_finite_float_exponents_are_accepted():
    assert parse(NAN_SRC % '"scale":1.5e3,"gain":-2E-3').n_sources == 1


def test_a_channel_of_each_known_kind_is_accepted():
    kinds = sorted(acm_config.CHANNEL_KINDS)
    chans = [{"code": "c%d" % i, "kind": k} for i, k in enumerate(kinds)]

    assert parse(doc(src(channels=chans))).n_sources == 1


def test_a_source_kind_the_manager_cannot_build_is_never_accepted():
    # manager.apply_config silently skips edge/http_node, so a file declaring them would be a no-op
    assert "edge" not in acm_config.SOURCE_KINDS and "http_node" not in acm_config.SOURCE_KINDS
    for kind in sorted(acm_config.SOURCE_KINDS):
        extra = {"profile": "p"} if kind == "serial" else {}      # a serial source needs a profile
        assert parse(doc(src(kind=kind, **extra), profiles=[{"code": "p"}])).n_sources == 1


def test_the_same_channel_code_in_two_different_sources_is_fine():
    assert parse(doc(src("a"), src("b"))).n_sources == 2


def test_unhashable_kind_values_are_config_errors_not_type_errors():
    # regression (review round 1): json gives list/dict for a typo such as  "kind": ["sim"]
    for bad in (["sim"], {"a": 1}):
        with pytest.raises(ConfigError):
            parse(doc(src(kind=bad)))
        with pytest.raises(ConfigError):
            parse(doc(src(channels=[{"code": "c1", "kind": bad}])))


def test_a_name_with_a_trailing_newline_is_rejected_but_the_plain_name_is_fine():
    assert parse(doc(src("a", serial="S1", channels=[{"code": "c1"}]))).n_sources == 1
    for bad in ("a\n", "a\r\n", "a\n\n", "a ", "\na"):
        with pytest.raises(ConfigError):
            parse(doc(src(bad)))


def test_profiles_are_optional_for_non_serial_sources_and_passed_through_untouched():
    built = parse(doc(src(), profiles=[{"code": "p", "terminator": "\r\n"}]))

    assert built.cfg["profiles"] == [{"code": "p", "terminator": "\r\n"}]
    assert parse(doc(src())).cfg["profiles"] == []


def serial_doc(p1_extra=None, p2_extra=None, p3_extra=None):
    """Two serial sources on two different profiles + an unused profile + a sim source."""
    return doc(
        src("s1", kind="serial", profile="p1", port="/dev/ttyUSB0"),
        src("s2", kind="serial", profile="p2", port="/dev/ttyUSB1"),
        src("sim1"),
        profiles=[dict({"code": "p1", "terminator": "\r\n"}, **(p1_extra or {})),
                  dict({"code": "p2", "terminator": "\n"}, **(p2_extra or {})),
                  dict({"code": "p3", "terminator": ";"}, **(p3_extra or {}))])


def test_a_serial_source_with_an_existing_profile_is_accepted():
    built = parse(serial_doc())

    assert built.n_sources == 3
    assert built.cfg["sources"][0]["profile"] == "p1"          # the reference stays in the source cfg
    assert [c["code"] for c in built.cfg["profiles"]] == ["p1", "p2", "p3"]


def test_changing_a_profile_changes_the_rev_of_exactly_the_serial_sources_using_it():
    before = revs(serial_doc())

    after_p1 = revs(serial_doc(p1_extra={"terminator": "\r"}))
    after_p2 = revs(serial_doc(p2_extra={"parser": "weight"}))

    assert after_p1["s1"] != before["s1"]
    assert after_p1["s2"] == before["s2"] and after_p1["sim1"] == before["sim1"]
    assert after_p2["s2"] != before["s2"]
    assert after_p2["s1"] == before["s1"] and after_p2["sim1"] == before["sim1"]


def test_changing_an_unused_profile_or_adding_one_changes_no_source_rev():
    before = revs(serial_doc())

    assert revs(serial_doc(p3_extra={"terminator": "!"})) == before
    extra = serial_doc()
    extra["profiles"].append({"code": "p4"})
    assert revs(extra) == before


def test_profile_key_order_does_not_change_the_serial_rev():
    original = serial_doc()
    shuffled = serial_doc()
    shuffled["profiles"][0] = {k: original["profiles"][0][k]
                               for k in reversed(list(original["profiles"][0]))}

    assert revs(shuffled) == revs(original)


def test_a_profile_change_changes_the_file_rev_but_not_a_sim_sources_rev():
    one, two = parse(serial_doc()), parse(serial_doc(p1_extra={"terminator": "\r"}))

    assert one.rev != two.rev
    assert one.source_revs["sim1"] == two.source_revs["sim1"]
    assert one.cfg["sources"][0]["config_rev"] == one.source_revs["s1"]


def test_pointing_a_serial_source_at_another_profile_changes_its_rev():
    a = serial_doc()
    b = serial_doc()
    b["sources"][0]["profile"] = "p3"

    assert revs(a)["s1"] != revs(b)["s1"]


def test_the_serial_rev_still_ignores_remote_write_channels():
    a = serial_doc()
    b = serial_doc()
    b["sources"][0]["channels"].append({"code": "relay"})
    a["sources"][0]["channels"].append({"code": "relay"})
    b["sources"][0]["remote_write_channels"] = ["relay"]

    assert revs(a) == revs(b)


# ======================================================================
# 2. the cfg that SourceManager.apply_config eats
# ======================================================================
def two_sources():
    return doc(
        src("a", serial="SCALE-A", endpoint="10.0.0.1:502", poll_ms=500,
            channels=[{"code": "weight", "kind": "measure"}, {"code": "relay", "kind": "state"}],
            remote_write_channels=["relay"]),
        src("b", endpoint="10.0.0.2:502", channels=[{"code": "temp", "kind": "measure"}]),
        profiles=[{"code": "scale_p", "terminator": "\r\n"}])


def test_cfg_has_sources_devices_and_the_source_back_reference_on_every_channel():
    built = parse(two_sources())

    cfg = built.cfg
    assert [s["code"] for s in cfg["sources"]] == ["a", "b"]
    assert [d["serial"] for d in cfg["devices"]] == ["SCALE-A", "b"]
    for dev, code in zip(cfg["devices"], ("a", "b")):
        assert dev["channels"] and all(ch["source"] == code for ch in dev["channels"])
    assert [c["code"] for c in cfg["devices"][0]["channels"]] == ["weight", "relay"]
    assert cfg["devices"][0]["channels"][0] == {"code": "weight", "kind": "measure", "source": "a"}
    assert cfg["profiles"] == [{"code": "scale_p", "terminator": "\r\n"}]
    assert cfg["config_version"] == built.rev


def test_the_device_serial_is_the_one_manager_build_uses_serial_or_code():
    cfg = parse(two_sources()).cfg

    for source, dev in zip(cfg["sources"], cfg["devices"]):
        assert dev["serial"] == (source.get("serial") or source["code"])


def test_the_source_dict_has_no_channels_and_no_remote_write_channels():
    cfg = parse(two_sources()).cfg

    for source in cfg["sources"]:
        assert "channels" not in source
        assert "remote_write_channels" not in source
    assert cfg["sources"][0]["endpoint"] == "10.0.0.1:502" and cfg["sources"][0]["poll_ms"] == 500


def test_building_the_cfg_does_not_mutate_the_parsed_input_between_calls():
    text = json.dumps(two_sources())

    assert parse_sources(text).cfg == parse_sources(text).cfg


def revs(obj):
    return parse(obj).source_revs


def test_config_rev_is_a_stable_per_source_hash_carried_into_the_source_cfg():
    built = parse(two_sources())

    assert built.source_revs.keys() == {"a", "b"}
    assert built.source_revs["a"] != built.source_revs["b"]
    for source in built.cfg["sources"]:
        assert source["config_rev"] == built.source_revs[source["code"]]
        assert isinstance(source["config_rev"], str) and len(source["config_rev"]) == 16
    assert revs(two_sources()) == built.source_revs                # deterministic


@pytest.mark.parametrize("edit", [
    lambda d: d["sources"][0]["channels"].append({"code": "extra"}),
    lambda d: d["sources"][0]["channels"][0].update(kind="event"),
    lambda d: d["sources"][0]["channels"][0].update(poll_ms=250),
    lambda d: d["sources"][0].update(endpoint="10.0.0.99:502"),
    lambda d: d["sources"][0].update(poll_ms=900),
    lambda d: d["sources"][0].update(points=[{"ch": "weight", "reg": "40001"}]),
    lambda d: d["sources"][0].update(serial="SCALE-A2"),
    lambda d: d["sources"][0].update(kind="mqtt"),
], ids=["channel_added", "channel_kind", "channel_poll", "endpoint", "poll", "points", "serial",
        "kind"])
def test_changing_one_source_changes_only_that_sources_rev(edit):
    before = revs(two_sources())
    changed = two_sources()
    edit(changed)

    after = revs(changed)

    assert after["a"] != before["a"]
    assert after["b"] == before["b"]


def test_changing_the_second_source_leaves_the_first_rev_alone():
    before = revs(two_sources())
    changed = two_sources()
    changed["sources"][1]["endpoint"] = "10.0.0.77:502"

    after = revs(changed)

    assert after["b"] != before["b"] and after["a"] == before["a"]


@pytest.mark.parametrize("rw", [[], ["weight"], ["weight", "relay"], ["relay", "weight"]])
def test_changing_remote_write_channels_changes_no_source_rev(rw):
    base = two_sources()
    base["sources"][0]["remote_write_channels"] = []
    changed = two_sources()
    changed["sources"][0]["remote_write_channels"] = rw

    before, after = parse(base), parse(changed)

    assert after.source_revs == before.source_revs
    assert ([s["config_rev"] for s in after.cfg["sources"]]
            == [s["config_rev"] for s in before.cfg["sources"]])
    assert after.remote_write == frozenset(("SCALE-A", c) for c in rw)


def test_dropping_remote_write_channels_entirely_changes_no_rev_either():
    with_rw = two_sources()
    no_rw = copy.deepcopy(with_rw)
    del no_rw["sources"][0]["remote_write_channels"]

    assert revs(no_rw) == revs(with_rw)


def test_key_order_does_not_change_any_rev():
    original = two_sources()
    reordered = {"profiles": original["profiles"], "sources": []}
    for s in original["sources"]:
        s2 = {k: s[k] for k in reversed(list(s))}
        s2["channels"] = [{k: c[k] for k in reversed(list(c))} for c in s["channels"]]
        reordered["sources"].append(s2)

    assert revs(reordered) == revs(original)
    assert parse(reordered).cfg["sources"][0]["config_rev"] == revs(original)["a"]


def test_source_order_in_the_file_does_not_change_the_per_source_revs():
    original = two_sources()
    swapped = copy.deepcopy(original)
    swapped["sources"].reverse()

    assert revs(swapped) == revs(original)


def test_a_nested_value_change_inside_points_changes_the_rev():
    base = doc(src(points=[{"ch": "c1", "reg": "40001", "scale": 1.0}]))
    other = doc(src(points=[{"ch": "c1", "reg": "40001", "scale": 2.0}]))

    assert revs(base) != revs(other)


def test_the_file_rev_changes_with_any_content_change_and_is_stable_otherwise():
    base = two_sources()
    other = two_sources()
    other["profiles"][0]["terminator"] = "\n"

    assert parse(base).rev == parse(two_sources()).rev
    assert parse(other).rev != parse(base).rev
    assert parse(other).source_revs == parse(base).source_revs      # profiles are not per-source


def test_remote_write_set_is_keyed_by_the_device_serial_not_by_the_source_code():
    built = parse(two_sources())

    assert built.remote_write == frozenset({("SCALE-A", "relay")})


def test_the_parsed_config_object_is_frozen():
    built = parse(doc(src()))

    with pytest.raises(Exception):
        built.rev = "x"


# ======================================================================
# 3. watcher with a real SourceManager and sim sources
# ======================================================================
class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


async def wait_loaded(w, timeout=3.0):
    """start() only creates the background task: wait (bounded) for the first load to finish."""
    deadline = asyncio.get_running_loop().time() + timeout
    while w.status()["state"] == "idle":
        assert asyncio.get_running_loop().time() < deadline, "first load never finished"
        await asyncio.sleep(0.005)


class Rig:
    """`interval` is 1 h by default so the background loop never races the manual poll_once()
    calls (the first load runs at once inside the loop, before any sleep); loop tests pass 0.05."""

    def __init__(self, tmp_path, interval=3600.0):
        self.path = tmp_path / "acm_sources.json"
        self.values = []
        self.mgr = SourceManager(lambda *a: self.values.append(a))
        self.clock = Clock()
        self.mono = Clock()                                     # fake time.monotonic
        self.mono.now = 5000.0
        self.w = AcmConfigWatcher(self.mgr, path_fn=lambda: self.path, interval=interval,
                                  clock=self.clock, mono=self.mono)
        self._t = 1_700_000_000_000_000_000

    async def boot(self):
        await self.w.start()
        await wait_loaded(self.w)

    def write(self, content, same_stamp=False):
        if isinstance(content, bytes):
            data = content
        else:
            data = (content if isinstance(content, str) else json.dumps(content)).encode("utf-8")
        self.path.write_bytes(data)
        if not same_stamp:
            self._t += 10 ** 9
        os.utime(self.path, ns=(self._t, self._t))

    def driver(self, code):
        return self.mgr.get_driver(code)

    async def close(self):
        # bounded: a stop() that forgets to cancel the poller must fail, not hang the suite
        await asyncio.wait_for(self.w.stop(), 3)
        await self.mgr.shutdown()


@pytest.fixture
async def rig(tmp_path):
    r = Rig(tmp_path)
    yield r
    await r.close()


@pytest.fixture
async def fast_rig(tmp_path):
    r = Rig(tmp_path, interval=0.05)
    yield r
    await r.close()


def errors(caplog):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno >= logging.ERROR]


def warnings(caplog):
    return [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]


def good(*extra):
    return doc(src("a", serial="SCALE-A", channels=[{"code": "weight"}, {"code": "relay"}],
                   remote_write_channels=["relay"]),
               src("b", channels=[{"code": "temp"}]), *extra)


async def test_start_applies_the_file_at_once_without_waiting_for_the_poll(rig):
    rig.write(good())

    await rig.boot()

    assert rig.driver("a") is not None and rig.driver("b") is not None
    st = rig.w.status()
    assert st["state"] == "ok" and st["error"] == "" and st["sources"] == 2
    assert st["rev"] == rig.w.current.rev and st["last_ok_ts"] == 1000.0
    assert rig.w._task is not None and not rig.w._task.done()


async def test_the_real_manager_runs_the_built_cfg_end_to_end(rig):
    rig.write(good())

    await rig.boot()
    await asyncio.sleep(0.1)                                    # sim emits at once

    drv = rig.driver("a")
    assert drv.kind == "sim"
    # the routing key manager._route uses is (device serial, channel) -> source code
    assert rig.mgr.driver_for_channel("SCALE-A", "weight") is drv
    assert rig.mgr.driver_for_channel("b", "temp") is rig.driver("b")
    assert rig.mgr.driver_for_channel("a", "weight") is None    # the code is NOT the serial here
    assert rig.mgr.known_serials() == ["SCALE-A", "b"]
    # driver cfg: no channels / remote_write_channels inside, channels handed over separately
    assert "channels" not in drv.cfg and "remote_write_channels" not in drv.cfg
    assert [c["code"] for c in drv.channels] == ["weight", "relay"]
    assert all(c["source"] == "a" for c in drv.channels)
    # the serial the driver emits with is the serial of the device entry
    assert {v[0] for v in rig.values} == {"SCALE-A", "b"}
    assert rig.mgr.config_rev == rig.w.current.rev


async def test_a_changed_file_restarts_only_the_changed_source(rig):
    rig.write(good())
    await rig.boot()
    a0, b0 = rig.driver("a"), rig.driver("b")

    changed = good()
    changed["sources"][0]["channels"].append({"code": "extra"})
    rig.write(changed)
    await rig.w.poll_once()

    assert rig.driver("a") is not a0 and rig.driver("b") is b0
    assert a0._task is None                                       # the old a was stopped
    assert b0._task is not None and not b0._task.done()           # b kept running, untouched
    assert [c["code"] for c in rig.driver("a").channels] == ["weight", "relay", "extra"]


async def test_changing_only_remote_write_channels_restarts_nothing_but_updates_the_gate(rig):
    rig.write(good())
    await rig.boot()
    a0, b0 = rig.driver("a"), rig.driver("b")
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert rig.w.remote_write_allowed("SCALE-A", "weight") is False

    changed = good()
    changed["sources"][0]["remote_write_channels"] = ["weight"]
    rig.write(changed)
    await rig.w.poll_once()

    assert rig.driver("a") is a0 and rig.driver("b") is b0
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is False
    assert rig.w.remote_write_allowed("SCALE-A", "weight") is True


async def test_removing_a_source_from_the_file_stops_its_driver(rig):
    rig.write(good())
    await rig.boot()
    b0 = rig.driver("b")

    rig.write(doc(good()["sources"][0]))
    await rig.w.poll_once()

    assert rig.driver("b") is None and b0._task is None
    assert rig.driver("a") is not None
    assert rig.w.status()["sources"] == 1


async def test_an_unchanged_file_is_not_re_applied(rig, monkeypatch):
    rig.write(good())
    await rig.boot()
    calls = []
    real = rig.mgr.apply_config

    async def spy(cfg):
        calls.append(cfg)
        await real(cfg)
    monkeypatch.setattr(rig.mgr, "apply_config", spy)

    for _ in range(3):
        await rig.w.poll_once()

    assert calls == []


async def test_a_bad_file_keeps_the_previous_config_and_reports_the_error(rig):
    rig.write(good())
    await rig.boot()
    a0, b0 = rig.driver("a"), rig.driver("b")
    old_rev = rig.w.current.rev
    rig.clock.now = 2000.0

    rig.write(doc(src("a", kind="bogus")))
    await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "error" and "kind" in st["error"]
    assert st["sources"] == 2 and st["rev"] == old_rev           # still the previous config
    assert st["last_ok_ts"] == 1000.0                             # not bumped by a failure
    assert rig.driver("a") is a0 and rig.driver("b") is b0
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert rig.mgr.config_rev == old_rev


@pytest.mark.parametrize("bad", [
    b"", b"   \n", b"{", b"\xff\xfe\x00", b'{"sources":[{"code":"x"}]}',
    b'{"sources":[],"sources":[]}', b"[1]", b"{}", b'{"sources": []}', b'{"profiles": []}',
], ids=["empty_file", "blank", "truncated", "non_utf8", "invalid_source", "dup_key", "root_list",
        "empty_object", "empty_sources", "no_sources_key"])
async def test_every_kind_of_broken_file_keeps_the_running_config(rig, bad):
    rig.write(good())
    await rig.boot()
    a0 = rig.driver("a")

    rig.write(bad)
    await rig.w.poll_once()

    assert rig.w.status()["state"] == "error" and rig.w.status()["error"]
    assert rig.driver("a") is a0 and rig.w.status()["sources"] == 2


async def test_a_broken_file_is_logged_once_per_change_not_every_poll(rig, caplog):
    rig.write(good())
    await rig.boot()
    caplog.clear()

    rig.write("{ not json")
    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(6):                                        # 6 poll ticks, same broken file
            await rig.w.poll_once()
    first = errors(caplog)

    rig.write(json.dumps(doc(src("a", kind="bogus"))))            # the file changes, still broken
    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(4):
            await rig.w.poll_once()

    assert len(first) == 1
    assert len(errors(caplog)) == 2


async def test_a_new_error_after_a_recovery_is_logged_again_even_with_the_same_message(rig, caplog):
    rig.write(good())
    await rig.boot()
    caplog.clear()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        rig.write("{ not json")
        await rig.w.poll_once()
        rig.write(good())
        await rig.w.poll_once()
        rig.write("{ not json")
        await rig.w.poll_once()

    assert len(errors(caplog)) == 2


async def test_a_good_file_again_recovers_and_clears_the_error(rig):
    rig.write(good())
    await rig.boot()
    rig.write("{ not json")
    await rig.w.poll_once()
    assert rig.w.status()["state"] == "error"
    rig.clock.now = 3000.0

    fixed = good()
    fixed["sources"][1]["channels"] = [{"code": "temp"}, {"code": "hum"}]
    rig.write(fixed)
    await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "ok" and st["error"] == "" and st["last_ok_ts"] == 3000.0
    assert [c["code"] for c in rig.driver("b").channels] == ["temp", "hum"]


async def test_a_missing_file_at_boot_is_a_state_not_a_crash(rig, caplog):
    assert not rig.path.exists()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()
        for _ in range(4):
            await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "missing" and st["sources"] == 0 and st["rev"] == ""
    assert st["last_ok_ts"] == 0.0
    assert rig.path.name in st["error"] and str(rig.path.parent) not in st["error"]   # name only
    assert rig.w.current is None and rig.mgr.status_rows() == []
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is False
    assert len(warnings(caplog)) == 1 and errors(caplog) == []
    assert rig.w._task is not None and not rig.w._task.done()    # the poller keeps running


async def test_the_file_appearing_after_a_missing_boot_is_picked_up(rig):
    await rig.boot()
    assert rig.w.status()["state"] == "missing"

    rig.write(good())
    await rig.w.poll_once()

    assert rig.w.status()["state"] == "ok" and rig.driver("a") is not None


async def test_a_file_deleted_later_keeps_the_running_config(rig, caplog):
    rig.write(good())
    await rig.boot()
    a0 = rig.driver("a")
    caplog.clear()

    rig.path.unlink()
    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(3):
            await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "missing" and st["sources"] == 2
    assert rig.w.current is not None and rig.driver("a") is a0
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert len(warnings(caplog)) == 1 and errors(caplog) == []


async def test_the_file_recreated_after_a_delete_is_applied_even_if_identical(rig):
    rig.write(good())
    await rig.boot()
    a0 = rig.driver("a")
    rig.path.unlink()
    await rig.w.poll_once()

    rig.write(good(), same_stamp=True)                         # same bytes, same mtime as before
    await rig.w.poll_once()

    assert rig.w.status()["state"] == "ok"
    assert rig.driver("a") is a0                              # same rev -> not restarted


async def test_reload_now_forces_a_re_read_even_when_mtime_and_size_are_unchanged(rig):
    first = doc(src("a", channels=[{"code": "c1"}]))
    second = doc(src("a", channels=[{"code": "c2"}]))
    assert len(json.dumps(first)) == len(json.dumps(second))
    rig.write(first)
    await rig.boot()
    a0 = rig.driver("a")

    rig.write(second, same_stamp=True)                         # identical (mtime_ns, size)
    await rig.w.poll_once()                                    # the unforced poll cannot see it
    assert rig.driver("a") is a0

    status = await rig.w.reload_now()

    assert status["state"] == "ok"
    assert rig.driver("a") is not a0
    assert [c["code"] for c in rig.driver("a").channels] == ["c2"]


async def test_reload_now_returns_the_status_including_an_error(rig):
    rig.write("{ not json")

    status = await rig.w.reload_now()

    assert status["state"] == "error" and status["error"]
    assert set(status) == {"state", "error", "sources", "rev", "last_ok_ts"}


async def test_a_failing_apply_config_keeps_the_old_config_and_reports_it(rig, monkeypatch, caplog):
    rig.write(good())
    await rig.boot()
    old = rig.w.current
    a0 = rig.driver("a")

    async def boom(cfg):
        raise RuntimeError("boom " + MARKER)
    monkeypatch.setattr(rig.mgr, "apply_config", boom)
    changed = good()
    changed["sources"][0]["endpoint"] = "x:1"
    rig.write(changed)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "error" and "RuntimeError" in st["error"]
    assert MARKER not in st["error"]                           # exception text is not echoed
    assert rig.w.current is old and st["rev"] == old.rev
    assert rig.driver("a") is a0
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert len(errors(caplog)) >= 1


async def test_after_an_apply_failure_reload_now_applies_the_same_file_once_fixed(rig, monkeypatch):
    rig.write(good())
    await rig.boot()
    real = rig.mgr.apply_config

    async def boom(cfg):
        raise RuntimeError("boom")
    monkeypatch.setattr(rig.mgr, "apply_config", boom)
    changed = good()
    changed["sources"][1]["endpoint"] = "y:2"
    rig.write(changed)
    await rig.w.poll_once()
    assert rig.w.status()["state"] == "error"

    monkeypatch.setattr(rig.mgr, "apply_config", real)
    status = await rig.w.reload_now()

    assert status["state"] == "ok" and rig.w.current.rev == parse(changed).rev


@pytest.mark.parametrize("kind", [["sim"], {"a": 1}])
async def test_an_unhashable_kind_in_the_file_is_an_error_state_not_a_crash(rig, kind):
    # regression: `kind not in frozenset` raised TypeError for list/dict kinds (review round 1)
    rig.write(doc(src(kind=kind)))

    await rig.boot()                                        # must not raise
    assert rig.w._task is not None and not rig.w._task.done()

    st = rig.w.status()
    assert st["state"] == "error" and "kind" in st["error"]
    assert rig.w.current is None


async def test_the_poller_picks_up_a_change_by_itself_and_stop_cancels_it(fast_rig):
    rig = fast_rig
    rig.write(good())
    await rig.boot()
    first_task = rig.w._task
    await rig.w.start()                                     # idempotent: no second poller
    assert rig.w._task is first_task
    changed = good()
    changed["sources"][1]["channels"] = [{"code": "temp"}, {"code": "hum"}]

    rig.write(changed)
    for _ in range(60):                                        # up to ~3 s at 0.05 s/tick
        if rig.w.current.rev == parse(changed).rev:
            break
        await asyncio.sleep(0.05)

    assert rig.w.current.rev == parse(changed).rev
    await asyncio.wait_for(rig.w.stop(), 3)
    assert first_task.done() and rig.w._task is None


async def test_the_poll_loop_survives_an_unexpected_exception(fast_rig, monkeypatch, caplog):
    rig = fast_rig
    rig.write(good())
    await rig.boot()
    real = rig.w.poll_once
    calls = []

    async def flaky(force=False):
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("surprise")
        await real(force=force)
    monkeypatch.setattr(rig.w, "poll_once", flaky)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(60):
            if len(calls) >= 3:
                break
            await asyncio.sleep(0.05)

    assert len(calls) >= 3
    assert not rig.w._task.done()
    assert any("bất ngờ" in r.getMessage() for r in errors(caplog))


async def test_a_directory_in_place_of_the_file_is_an_error_state(rig):
    rig.path.mkdir()

    await rig.boot()

    assert rig.w.status()["state"] == "error" and rig.w.current is None


async def test_the_watcher_status_has_exactly_the_documented_keys_and_no_file_content(rig):
    rig.write(good(), same_stamp=False)
    secret = doc(src("a", auth={"password": MARKER}))
    rig.write(secret)

    await rig.boot()

    st = rig.w.status()
    assert set(st) == {"state", "error", "sources", "rev", "last_ok_ts"}
    assert MARKER not in json.dumps(st)


async def test_before_any_load_nothing_is_remote_writable(rig):
    assert rig.w.current is None
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is False
    assert rig.w.status() == {"state": "idle", "error": "", "sources": 0, "rev": "",
                              "last_ok_ts": 0.0}


async def test_remote_write_allowed_is_exact_on_serial_and_channel(rig):
    rig.write(good())
    await rig.boot()

    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True
    assert rig.w.remote_write_allowed("a", "relay") is False         # the code, not the serial
    assert rig.w.remote_write_allowed("SCALE-A", "weight") is False  # declared but not writable
    assert rig.w.remote_write_allowed("b", "temp") is False
    assert rig.w.remote_write_allowed("SCALE-A", "nope") is False
    assert rig.w.remote_write_allowed("", "") is False


# ---- first load runs in the background -----------------------------------
async def test_start_returns_before_the_first_load_finishes_and_status_is_idle_until_then(tmp_path):
    path = tmp_path / "f.json"
    path.write_text(json.dumps(doc(src("a"))))
    gate = GateManager()
    w = AcmConfigWatcher(gate, path_fn=lambda: path, interval=3600.0)
    idle = {"state": "idle", "error": "", "sources": 0, "rev": "", "last_ok_ts": 0.0}
    assert w.status() == idle
    try:
        await asyncio.wait_for(w.start(), 1)                 # would hang if start() awaited the load
        await asyncio.wait_for(gate.entered.wait(), 2)       # the load did begin, in the background
        assert w.status() == idle and w.current is None
        assert w.remote_write_allowed("a", "c1") is False

        gate.release.set()
        await wait_loaded(w)

        assert w.status()["state"] == "ok" and w.status()["sources"] == 1
        assert len(gate.applied) == 1
    finally:
        gate.release.set()
        await asyncio.wait_for(w.stop(), 3)


async def test_stop_cancels_a_first_load_that_is_still_stuck_in_apply_config(tmp_path):
    path = tmp_path / "f.json"
    path.write_text(json.dumps(doc(src("a"))))
    gate = GateManager()                                      # never released
    w = AcmConfigWatcher(gate, path_fn=lambda: path, interval=3600.0)
    await w.start()
    await asyncio.wait_for(gate.entered.wait(), 2)
    task = w._task

    await asyncio.wait_for(w.stop(), 3)

    assert task.done() and w._task is None and w.status()["state"] == "idle"


# ---- the poll lock: apply_config calls never overlap ---------------------
async def _let_the_loop_run():
    """Give every runnable task (a second caller that would start its own apply_config if nothing
    held it back) plenty of turns before the caller inspects the overlap counter."""
    for _ in range(20):
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)


async def test_reload_now_during_the_first_load_waits_for_it_and_never_overlaps(tmp_path):
    path = tmp_path / "f.json"
    path.write_text(json.dumps(doc(src("a"))))
    probe = OverlapProbe()
    w = AcmConfigWatcher(probe, path_fn=lambda: path, interval=3600.0)
    reload_task = None
    try:
        await w.start()
        await asyncio.wait_for(probe.entered.wait(), 2)          # first load is inside apply_config
        reload_task = asyncio.create_task(w.reload_now())
        await _let_the_loop_run()

        assert probe.active == 1 and not reload_task.done()      # held back by the poll lock
        probe.release.set()
        status = await asyncio.wait_for(reload_task, 3)
        await wait_loaded(w)

        assert probe.max_active == 1 and probe.active == 0
        assert len(probe.applied) == 2                           # both forced loads ran, in turn
        assert status["state"] == "ok" and w.status()["state"] == "ok"
    finally:
        probe.release.set()
        if reload_task is not None:
            await asyncio.gather(reload_task, return_exceptions=True)
        await asyncio.wait_for(w.stop(), 3)


async def test_two_forced_polls_never_run_apply_config_at_the_same_time(tmp_path):
    path = tmp_path / "f.json"
    path.write_text(json.dumps(doc(src("a"))))
    probe = OverlapProbe()
    w = AcmConfigWatcher(probe, path_fn=lambda: path, interval=3600.0)
    first = asyncio.create_task(w.poll_once(force=True))
    second = None
    try:
        await asyncio.wait_for(probe.entered.wait(), 2)
        second = asyncio.create_task(w.reload_now())             # the /ops button, concurrently
        await _let_the_loop_run()

        assert probe.active == 1 and not first.done() and not second.done()
        probe.release.set()
        await asyncio.wait_for(asyncio.gather(first, second), 3)

        assert probe.max_active == 1 and probe.active == 0
        assert len(probe.applied) == 2
        assert w.status()["state"] == "ok"
    finally:
        probe.release.set()
        await asyncio.gather(first, *([second] if second else []), return_exceptions=True)


async def test_reload_now_during_a_partial_retry_waits_for_it_and_never_overlaps(tmp_path):
    path = tmp_path / "f.json"
    path.write_text(json.dumps(doc(src("a"), src("b"))))
    probe = OverlapProbe()
    probe.release.set()                                          # the initial load passes straight
    probe.fail_codes = {"b"}                                     # b never comes up -> partial
    mono = Clock()
    mono.now = 5000.0
    w = AcmConfigWatcher(probe, path_fn=lambda: path, interval=3600.0, mono=mono)
    await w.poll_once(force=True)
    assert w.status()["state"] == "partial" and len(probe.applied) == 1

    probe.release.clear()                                        # the retry now hangs in apply_config
    probe.entered.clear()
    mono.now = 5030.0
    retry = asyncio.create_task(w.poll_once())
    reload_task = None
    try:
        await asyncio.wait_for(probe.entered.wait(), 2)
        reload_task = asyncio.create_task(w.reload_now())
        await _let_the_loop_run()

        assert probe.active == 1 and not reload_task.done()
        probe.release.set()
        await asyncio.wait_for(asyncio.gather(retry, reload_task), 3)

        assert probe.max_active == 1 and probe.active == 0
        assert len(probe.applied) == 3                           # first load, retry, forced reload
        assert w.status()["state"] == "partial"                  # b is still down: honest
    finally:
        probe.release.set()
        await asyncio.gather(retry, *([reload_task] if reload_task else []), return_exceptions=True)


# ---- os.stat failing with something other than FileNotFoundError -----------
async def test_a_stat_permission_error_is_an_error_state_once_and_recovers(rig, monkeypatch, caplog):
    rig.write(good())
    await rig.boot()
    cur, a0 = rig.w.current, rig.driver("a")
    real_stat, calls = os.stat, []

    def stat(p, *args, **kw):
        if os.fspath(p) == str(rig.path):
            calls.append(p)
            raise PermissionError(13, "denied")
        return real_stat(p, *args, **kw)
    monkeypatch.setattr(os, "stat", stat)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.w.poll_once()
        await rig.w.poll_once()
        await rig.w.reload_now()

    st = rig.w.status()
    assert len(calls) == 3                                       # the broken stat was really hit
    assert st["state"] == "error" and "PermissionError" in st["error"]
    assert str(rig.path) not in st["error"]                      # no path in the reported text
    assert rig.w.current is cur and rig.driver("a") is a0        # the running config is kept
    assert rig.mgr.running_codes() == {"a", "b"}
    assert len(errors(caplog)) == 1                              # logged once, not per poll

    monkeypatch.setattr(os, "stat", real_stat)                   # the file is readable again
    await rig.w.poll_once()

    assert rig.w.status()["state"] == "ok" and rig.w.status()["error"] == ""
    assert rig.mgr.running_codes() == {"a", "b"}


async def test_the_loaded_message_carries_the_file_name_only(rig, caplog):
    rig.write(good())

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()

    loaded = [r.getMessage() for r in caplog.records if r.name == LOGGER and "đã nạp" in r.getMessage()]
    assert len(loaded) == 1
    assert rig.path.name in loaded[0] and str(rig.path.parent) not in loaded[0]


# ---- partial: some source did not start ---------------------------------
def failing_build(monkeypatch, bad):
    """A source in `bad` fails to build (what a PLC that is off does at connect time); every
    other source is built by the real SourceManager. No socket is involved."""
    real = SourceManager._build
    calls = []

    def build(self, src_cfg, channels):
        calls.append(src_cfg["code"])
        if src_cfg["code"] in bad:
            raise OSError("plc down")
        return real(self, src_cfg, channels)
    monkeypatch.setattr(SourceManager, "_build", build)
    return calls


async def test_a_source_that_cannot_start_makes_the_state_partial_not_ok(rig, monkeypatch, caplog):
    failing_build(monkeypatch, {"b"})
    rig.write(good())

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()

    st = rig.w.status()
    assert st["state"] == "partial"
    assert st["error"] == "nguồn chưa khởi động được: b"
    assert st["sources"] == 2 and st["rev"] == rig.w.current.rev == parse(good()).rev
    assert st["last_ok_ts"] == 0.0                              # never "ok" yet
    assert rig.mgr.running_codes() == {"a"}
    assert rig.driver("a") is not None and rig.driver("b") is None
    assert rig.driver("a")._task is not None and not rig.driver("a")._task.done()  # a keeps running
    assert rig.w.remote_write_allowed("SCALE-A", "relay") is True    # the new config IS current
    assert len(warnings(caplog)) == 1 and errors(caplog) == []
    assert not any("đã nạp" in r.getMessage() for r in caplog.records)


async def test_a_partial_apply_does_not_bump_last_ok_ts(rig, monkeypatch):
    rig.write(doc(src("a")))
    await rig.boot()
    assert rig.w.status()["last_ok_ts"] == 1000.0
    failing_build(monkeypatch, {"b"})
    rig.clock.now = 2000.0

    rig.write(doc(src("a"), src("b")))
    await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "partial" and st["last_ok_ts"] == 1000.0 and st["sources"] == 2


async def test_every_failing_source_is_listed_sorted_and_comma_separated(rig, monkeypatch):
    failing_build(monkeypatch, {"b", "a"})
    rig.write(good())

    await rig.boot()

    assert rig.w.status()["state"] == "partial"
    assert rig.w.status()["error"] == "nguồn chưa khởi động được: a, b"
    assert rig.mgr.running_codes() == set()


async def test_partial_retries_after_30_seconds_exactly_and_recovers(rig, monkeypatch, caplog):
    assert acm_config.PARTIAL_RETRY_S == 30.0
    bad = {"b"}
    calls = failing_build(monkeypatch, bad)
    rig.write(good())
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()                                         # mono == 5000.0 here
        a0 = rig.driver("a")
        assert calls.count("b") == 1

        rig.mono.now = 5029.99                                   # just inside the window
        await rig.w.poll_once()
        assert calls.count("b") == 1 and rig.w.status()["state"] == "partial"

        rig.mono.now = 5030.0                                    # window over: one retry, still down
        await rig.w.poll_once()
        assert calls.count("b") == 2 and rig.w.status()["state"] == "partial"

        rig.mono.now = 5059.99                                   # the next window starts from the retry
        await rig.w.poll_once()
        assert calls.count("b") == 2
        rig.mono.now = 5060.0
        await rig.w.poll_once()
        assert calls.count("b") == 3 and rig.w.status()["state"] == "partial"

        bad.clear()                                              # the PLC is switched on
        rig.mono.now = 5089.99
        await rig.w.poll_once()
        assert calls.count("b") == 3 and rig.w.status()["state"] == "partial"   # not before 30 s

        rig.clock.now = 4000.0
        rig.mono.now = 5090.0
        await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "ok" and st["error"] == "" and st["last_ok_ts"] == 4000.0
    assert rig.mgr.running_codes() == {"a", "b"} and rig.driver("b") is not None
    assert rig.driver("a") is a0 and calls.count("a") == 1      # a was never restarted by a retry
    assert len(warnings(caplog)) == 1                            # same message every retry: once
    assert any("đã nạp" in r.getMessage() for r in caplog.records)


async def test_once_ok_again_there_are_no_more_retries(rig, monkeypatch):
    bad = {"b"}
    calls = failing_build(monkeypatch, bad)
    rig.write(good())
    await rig.boot()
    bad.clear()
    rig.mono.now = 5030.0
    await rig.w.poll_once()
    assert rig.w.status()["state"] == "ok"
    n = len(calls)
    applies = []
    real = rig.mgr.apply_config

    async def spy(cfg):
        applies.append(cfg)
        await real(cfg)
    monkeypatch.setattr(rig.mgr, "apply_config", spy)

    for t in (5100.0, 6000.0, 9000.0):
        rig.mono.now = t
        await rig.w.poll_once()

    assert len(calls) == n and applies == []


async def test_partial_logs_again_when_the_set_of_failing_sources_changes(rig, monkeypatch, caplog):
    bad = {"a", "b"}
    failing_build(monkeypatch, bad)
    rig.write(good())
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()
        bad.discard("a")
        rig.mono.now = 5030.0
        await rig.w.poll_once()                                   # now only b is down

    assert rig.w.status()["error"] == "nguồn chưa khởi động được: b"
    assert len(warnings(caplog)) == 2


async def test_reload_now_does_not_wait_for_the_retry_window(rig, monkeypatch):
    bad = {"b"}
    failing_build(monkeypatch, bad)
    rig.write(good())
    await rig.boot()
    bad.clear()                                                   # mono has not moved

    status = await rig.w.reload_now()

    assert status["state"] == "ok" and rig.mgr.running_codes() == {"a", "b"}


async def test_a_corrected_file_leaves_partial_at_once_without_the_retry_window(rig, monkeypatch):
    failing_build(monkeypatch, {"b"})
    rig.write(good())
    await rig.boot()
    assert rig.w.status()["state"] == "partial"

    rig.write(doc(good()["sources"][0]))                          # b removed from the file
    await rig.w.poll_once()                                       # mono unchanged

    assert rig.w.status()["state"] == "ok" and rig.mgr.running_codes() == {"a"}


async def test_a_retry_that_raises_goes_to_error_and_keeps_the_config(rig, monkeypatch):
    """Pins a DOCUMENTED RESIDUAL, not a wished-for feature: once a partial retry's
    `apply_config` raises, the state becomes `error` and the automatic retrying STOPS (only a file
    change or reload_now() moves on). It is unreachable for a validated file (apply_config
    swallows per-source start errors), so it is accepted. A future change of this behaviour
    (e.g. keep retrying from `error`) must change this test on purpose."""
    failing_build(monkeypatch, {"b"})
    rig.write(good())
    await rig.boot()
    cur = rig.w.current

    boomed = []

    async def boom(cfg):
        boomed.append(cfg)
        raise RuntimeError("boom")
    monkeypatch.setattr(rig.mgr, "apply_config", boom)
    rig.mono.now = 5030.0
    await rig.w.poll_once()

    assert rig.w.status()["state"] == "error" and "RuntimeError" in rig.w.status()["error"]
    assert rig.w.current is cur
    rig.mono.now = 9000.0                                         # far past any retry window
    await rig.w.poll_once()
    assert len(boomed) == 1                                       # the residual: no more retries


# ---- a source whose driver start() raises (the real PLC-off path) ---------------
def failing_start(monkeypatch, bad):
    """`SimDriver.start` raises ConnectionError for the codes in `bad` (what ModbusDriver.start does
    for a PLC that is off: it raises AFTER `_build` succeeded). Every other source starts for real.
    No socket is involved."""
    real = SimDriver.start
    calls = []

    async def start(self):
        calls.append(self.code)
        if self.code in bad:
            raise ConnectionError("plc off")
        await real(self)
    monkeypatch.setattr(SimDriver, "start", start)
    return calls


async def test_a_driver_whose_start_raises_is_partial_never_running_and_is_retried(
        rig, monkeypatch, caplog):
    """Regression for R01: manager.apply_config must register a driver only AFTER start()
    succeeded; otherwise a source that never came up counts as running and the state reads ok."""
    bad = {"b"}
    calls = failing_start(monkeypatch, bad)
    rig.write(good())

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.boot()                                         # mono == 5000.0 here
        a0 = rig.driver("a")

        st = rig.w.status()
        assert st["state"] == "partial" and st["error"] == "nguồn chưa khởi động được: b"
        assert st["last_ok_ts"] == 0.0
        assert rig.mgr.running_codes() == {"a"} and rig.driver("b") is None
        assert a0 is not None and a0._task is not None and not a0._task.done()  # a keeps running
        assert calls.count("b") == 1 and calls.count("a") == 1

        rig.mono.now = 5029.99                                   # inside the window: no retry
        await rig.w.poll_once()
        assert calls.count("b") == 1 and rig.w.status()["state"] == "partial"

        rig.mono.now = 5030.0                                    # window over: retried, still down
        await rig.w.poll_once()
        assert calls.count("b") == 2 and rig.w.status()["state"] == "partial"
        assert rig.mgr.running_codes() == {"a"} and rig.driver("b") is None

        bad.clear()                                              # the PLC is switched on
        rig.clock.now = 4000.0
        rig.mono.now = 5060.0
        await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "ok" and st["error"] == "" and st["last_ok_ts"] == 4000.0
    assert rig.mgr.running_codes() == {"a", "b"}
    b = rig.driver("b")
    assert b is not None and b._task is not None and not b._task.done()
    assert rig.driver("a") is a0 and calls.count("a") == 1       # a was never restarted by a retry
    assert calls.count("b") == 3
    assert len(warnings(caplog)) == 1                            # same message every retry: once


async def test_every_driver_whose_start_raises_is_listed_and_none_is_running(rig, monkeypatch):
    failing_start(monkeypatch, {"a", "b"})
    rig.write(good())

    await rig.boot()

    assert rig.w.status()["state"] == "partial"
    assert rig.w.status()["error"] == "nguồn chưa khởi động được: a, b"
    assert rig.mgr.running_codes() == set()
    assert rig.driver("a") is None and rig.driver("b") is None


# ---- unexpected exceptions while reading/validating the file -------------------
@pytest.mark.parametrize("exc", [
    RuntimeError("boom " + MARKER), TypeError("unhashable"), KeyError("k"), AttributeError("a"),
    RecursionError("deep"), ZeroDivisionError("z"),
], ids=lambda e: type(e).__name__)
async def test_an_unexpected_error_while_reading_the_file_is_an_error_state_once(
        rig, monkeypatch, caplog, exc):
    rig.write(good())
    await rig.boot()
    old, a0 = rig.w.current, rig.driver("a")
    calls = []

    def boom(path):
        calls.append(path)
        raise exc
    monkeypatch.setattr(acm_config, "load_file", boom)
    rig.write(doc(src("a", endpoint="x:1")))

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await rig.w.poll_once()
        for _ in range(3):                                        # stamp saved: no retry per poll
            await rig.w.poll_once()

    st = rig.w.status()
    assert st["state"] == "error"
    assert st["error"] == "lỗi nội bộ khi đọc file (%s)" % type(exc).__name__
    assert MARKER not in st["error"]
    assert len(calls) == 1
    assert rig.w.current is old and rig.driver("a") is a0 and st["sources"] == 2
    logged = errors(caplog)
    # one traceback record + one status record, and nothing more over the 3 extra polls
    assert len(logged) == 2
    assert sum(1 for r in logged if r.exc_info is not None) == 1

    rig.write(doc(src("a", endpoint="x:2")))                      # the file changes -> read again
    await rig.w.poll_once()
    assert len(calls) == 2


async def test_start_never_raises_when_reading_the_file_blows_up_and_the_poller_survives(
        rig, monkeypatch):
    def boom(path):
        raise RuntimeError("boom")
    monkeypatch.setattr(acm_config, "load_file", boom)
    rig.write(good())

    await rig.boot()

    assert rig.w.status()["state"] == "error" and rig.w.current is None
    assert rig.w._task is not None and not rig.w._task.done()


async def test_reload_now_recovers_after_an_unexpected_read_error(rig, monkeypatch):
    real = acm_config.load_file

    def boom(path):
        raise RuntimeError("boom")
    monkeypatch.setattr(acm_config, "load_file", boom)
    rig.write(good())
    await rig.boot()
    assert rig.w.status()["state"] == "error"

    monkeypatch.setattr(acm_config, "load_file", real)
    status = await rig.w.reload_now()

    assert status["state"] == "ok" and rig.driver("a") is not None


# ---- default path: derived at USE time -----------------------------------
def test_default_path_follows_settings_state_dir_set_after_import(tmp_path):
    settings.state_dir = tmp_path / "one"
    first = default_path()
    settings.state_dir = tmp_path / "two"

    assert first == tmp_path / "one" / "acm_sources.json"
    assert default_path() == tmp_path / "two" / "acm_sources.json"


def test_default_path_honours_the_env_override_and_ignores_blank(tmp_path):
    settings.state_dir = tmp_path / "state"
    settings.acm_sources_file = str(tmp_path / "elsewhere" / "x.json")

    assert default_path() == tmp_path / "elsewhere" / "x.json"

    settings.acm_sources_file = "   "
    assert default_path() == tmp_path / "state" / "acm_sources.json"
    settings.acm_sources_file = "  " + str(tmp_path / "padded.json") + "  "
    assert default_path() == tmp_path / "padded.json"


async def test_a_default_watcher_reads_the_path_from_settings_every_time(tmp_path):
    (tmp_path / "s1").mkdir()
    (tmp_path / "s2").mkdir()
    (tmp_path / "s1" / "acm_sources.json").write_text(json.dumps(doc(src("one"))))
    (tmp_path / "s2" / "acm_sources.json").write_text(json.dumps(doc(src("two"))))
    mgr = SourceManager(lambda *a: None)
    w = AcmConfigWatcher(mgr)                                  # default path_fn
    assert w._interval == acm_config.POLL_INTERVAL_S == 5.0
    try:
        settings.state_dir = tmp_path / "s1"
        await w.poll_once()
        assert mgr.get_driver("one") is not None
        settings.state_dir = tmp_path / "s2"
        await w.poll_once()
        assert mgr.get_driver("two") is not None and mgr.get_driver("one") is None
    finally:
        await w.stop()
        await mgr.shutdown()


# ======================================================================
# 4. wiring: EdgeAgent + /ops
# ======================================================================
class StubManager:
    """Records apply_config; stands in for the real manager under TestClient (see module doc)."""

    def __init__(self):
        self.applied = []
        self.fail_codes = set()          # sources whose "driver" never comes up (PLC off, ...)
        self._running = set()

    async def apply_config(self, cfg):
        self.applied.append(cfg)
        self._running = {s["code"] for s in cfg["sources"]} - self.fail_codes

    def running_codes(self):
        return set(self._running)


class GateManager(StubManager):
    """apply_config blocks until `release` is set (a PLC that hangs its connect)."""

    def __init__(self):
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def apply_config(self, cfg):
        self.entered.set()
        await self.release.wait()
        await super().apply_config(cfg)


class OverlapProbe(GateManager):
    """GateManager that also counts how many apply_config calls are inside at the same time."""

    def __init__(self):
        super().__init__()
        self.active = 0
        self.max_active = 0

    async def apply_config(self, cfg):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await super().apply_config(cfg)
        finally:
            self.active -= 1


@pytest.fixture
def make_agent(tmp_path, monkeypatch):
    agents = []

    def build(profile):
        agent, _started, _pcm_calls = _make_agent(tmp_path, profile, monkeypatch)
        agents.append(agent)
        return agent
    yield build


def acm_app(make_agent, tmp_path, token=""):
    """FastAPI app over a profile-acm agent whose watcher reads tmp_path/sources.json and drives a
    StubManager (state_dir is where _make_agent put the SQLite files)."""
    agent = make_agent("acm")
    settings.setup_token = token
    stub = StubManager()
    path = tmp_path / "sources.json"
    agent.acm_config.manager = stub
    agent.acm_config._path_fn = lambda: path
    app = create_app()
    app.state.agent = agent
    return agent, stub, path, TestClient(app)


def basic(secret, user="anyuser"):  # secret-allow: test helper, fake credential
    raw = ("%s:%s" % (user, secret)).encode()  # secret-allow: test helper
    return {"Authorization": "Basic " + base64.b64encode(raw).decode()}


async def test_edge_agent_builds_the_watcher_only_for_profile_acm(make_agent):
    acm_agent = make_agent("acm")
    assert isinstance(acm_agent.acm_config, AcmConfigWatcher)
    assert acm_agent.acm_config.manager is acm_agent.manager
    assert make_agent("pcm").acm_config is None
    assert make_agent("smt").acm_config is None
    await acm_agent.odoo.aclose()


async def test_edge_agent_start_loads_the_default_file_and_stop_stops_everything(
        make_agent, tmp_path, monkeypatch):
    agent = make_agent("acm")
    (tmp_path / "acm_sources.json").write_text(json.dumps(doc(src("simx"))))   # default path
    order = []

    async def acm_start():
        order.append("acm.start")

    async def acm_stop():
        order.append("acm.stop")
    monkeypatch.setattr(agent.acm, "start", acm_start)
    monkeypatch.setattr(agent.acm, "stop", acm_stop)

    await agent.start()
    try:
        await wait_loaded(agent.acm_config)                            # first load is in the background
        assert order == ["acm.start"]
        assert agent.manager.get_driver("simx") is not None            # applied at boot
        assert agent.acm_config.status()["state"] == "ok"
        task = agent.acm_config._task
        assert task is not None and not task.done()
    finally:
        await asyncio.wait_for(agent.stop(), 5)

    assert task.done() and agent.acm_config._task is None
    assert agent.manager.get_driver("simx") is None                   # manager.shutdown ran
    assert order == ["acm.start", "acm.stop"]


async def test_edge_agent_start_without_a_sources_file_still_boots(make_agent, monkeypatch):
    agent = make_agent("acm")

    async def noop():
        return None
    monkeypatch.setattr(agent.acm, "start", noop)
    monkeypatch.setattr(agent.acm, "stop", noop)

    await agent.start()
    try:
        await wait_loaded(agent.acm_config)
        assert agent.acm_config.status()["state"] == "missing"
    finally:
        await agent.stop()


async def test_edge_agent_start_does_not_wait_for_a_slow_first_load(
        make_agent, tmp_path, monkeypatch):
    # a hung PLC makes apply_config wait for its connect: that must not hold up boot / enrolment
    agent = make_agent("acm")
    (tmp_path / "acm_sources.json").write_text(json.dumps(doc(src("simx"))))
    gate = GateManager()
    agent.acm_config.manager = gate
    order = []

    async def acm_start():
        order.append("acm.start")

    async def acm_stop():
        pass
    monkeypatch.setattr(agent.acm, "start", acm_start)
    monkeypatch.setattr(agent.acm, "stop", acm_stop)

    await asyncio.wait_for(agent.start(), 2)                          # returns while apply is stuck
    try:
        await asyncio.wait_for(gate.entered.wait(), 2)
        assert order == ["acm.start"]                                 # enrolment started meanwhile
        assert agent.acm_config.status()["state"] == "idle"
        gate.release.set()
        await wait_loaded(agent.acm_config)
        assert agent.acm_config.status()["state"] == "ok"
    finally:
        gate.release.set()
        await asyncio.wait_for(agent.stop(), 5)


# ---- POST /ops/acm/reload ----------------------------------------------------
async def test_reload_needs_the_basic_gate_when_a_setup_token_is_set(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path, token="sekret")  # secret-allow: test
    path.write_text(json.dumps(doc(src())))

    anon = client.post("/ops/acm/reload")
    wrong = client.post("/ops/acm/reload", headers=basic("wrong"))
    right = client.post("/ops/acm/reload", headers=basic("sekret"))

    assert anon.status_code == 401 and wrong.status_code == 401
    assert stub.applied and len(stub.applied) == 1                    # only the authorised call
    assert right.status_code == 200 and right.json()["ok"] is True
    await agent.odoo.aclose()


async def test_a_denied_reload_does_not_touch_the_watcher(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path, token="sekret")  # secret-allow: test
    path.write_text(json.dumps(doc(src())))

    r = client.post("/ops/acm/reload")

    assert r.status_code == 401
    assert stub.applied == [] and agent.acm_config.status()["state"] == "idle"
    await agent.odoo.aclose()


async def test_the_host_allow_list_also_guards_the_reload(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    path.write_text(json.dumps(doc(src())))
    settings.setup_allowed_hosts = "edge.example.com"

    r = client.post("/ops/acm/reload")                                # Host: testserver

    assert r.status_code == 421 and stub.applied == []
    await agent.odoo.aclose()


async def test_reload_rejects_a_foreign_origin_with_403(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path, token="sekret")  # secret-allow: test
    path.write_text(json.dumps(doc(src())))

    r = client.post("/ops/acm/reload", headers=dict(basic("sekret"), Origin="http://evil.example"))
    r2 = client.post("/ops/acm/reload", headers=dict(basic("sekret"),
                                                     Referer="http://evil.example/page"))

    assert r.status_code == 403 and r.json()["ok"] is False
    assert r2.status_code == 403
    assert stub.applied == [] and agent.acm_config.status()["state"] == "idle"
    await agent.odoo.aclose()


async def test_reload_accepts_the_same_origin_and_a_missing_origin(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    path.write_text(json.dumps(doc(src())))

    same = client.post("/ops/acm/reload", headers={"Origin": "http://testserver"})
    none = client.post("/ops/acm/reload")

    assert same.status_code == 200 and none.status_code == 200
    assert len(stub.applied) == 2                                      # each press forces a re-read
    await agent.odoo.aclose()


async def test_the_gate_is_checked_before_the_origin(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path, token="sekret")  # secret-allow: test

    r = client.post("/ops/acm/reload", headers={"Origin": "http://evil.example"})

    assert r.status_code == 401
    await agent.odoo.aclose()


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_reload_is_409_when_the_profile_is_not_acm(make_agent, profile):
    agent = make_agent(profile)
    app = create_app()
    app.state.agent = agent
    client = TestClient(app)

    r = client.post("/ops/acm/reload")

    assert r.status_code == 409 and r.json()["ok"] is False
    await agent.odoo.aclose()


async def test_reload_returns_ok_true_after_a_good_file_and_the_status(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    path.write_text(json.dumps(doc(src("a"), src("b"))))

    r = client.post("/ops/acm/reload")

    body = r.json()
    assert r.status_code == 200 and body["ok"] is True
    assert body["config"]["state"] == "ok" and body["config"]["sources"] == 2
    assert body["config"]["rev"] == stub.applied[0]["config_version"]
    await agent.odoo.aclose()


async def test_reload_returns_ok_false_with_the_error_for_a_bad_or_missing_file(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)

    missing = client.post("/ops/acm/reload")
    path.write_text(json.dumps(doc(src(kind="bogus"))))
    bad = client.post("/ops/acm/reload")

    assert missing.status_code == 200 and missing.json()["ok"] is False
    assert missing.json()["config"]["state"] == "missing"
    assert bad.status_code == 200 and bad.json()["ok"] is False
    assert bad.json()["config"]["state"] == "error" and "kind" in bad.json()["config"]["error"]
    assert stub.applied == []
    await agent.odoo.aclose()


async def test_reload_reports_ok_false_for_a_partial_apply_and_names_the_sources(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    stub.fail_codes = {"b", "a"}
    path.write_text(json.dumps(doc(src("a"), src("b"), src("c"))))

    r = client.post("/ops/acm/reload")

    body = r.json()
    assert r.status_code == 200 and body["ok"] is False
    assert body["config"]["state"] == "partial" and body["config"]["sources"] == 3
    assert body["config"]["error"] == "nguồn chưa khởi động được: a, b"
    assert body["config"]["last_ok_ts"] == 0.0
    state = client.get("/ops/api/state").json()["acm"]["config"]
    assert state["state"] == "partial" and "a, b" in state["error"]
    await agent.odoo.aclose()


async def test_reload_after_the_failing_source_comes_up_is_ok_again(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    stub.fail_codes = {"b"}
    path.write_text(json.dumps(doc(src("a"), src("b"))))
    assert client.post("/ops/acm/reload").json()["ok"] is False

    stub.fail_codes = set()
    r = client.post("/ops/acm/reload")

    assert r.json()["ok"] is True and r.json()["config"]["state"] == "ok"
    assert r.json()["config"]["error"] == ""
    await agent.odoo.aclose()


async def test_reload_is_post_only(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)

    assert client.get("/ops/acm/reload").status_code == 405
    await agent.odoo.aclose()


# ---- /ops/api/state --------------------------------------------------------------
async def test_ops_state_carries_acm_config_status_after_a_good_file(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    path.write_text(json.dumps(doc(src("a", auth={"password": MARKER}, endpoint="host:1"))))
    await agent.acm_config.poll_once()

    r = client.get("/ops/api/state")

    cfg = r.json()["acm"]["config"]
    assert r.status_code == 200
    assert set(cfg) == {"state", "error", "sources", "rev", "last_ok_ts"}
    assert cfg["state"] == "ok" and cfg["error"] == "" and cfg["sources"] == 1
    assert cfg["rev"] == agent.acm_config.current.rev and cfg["last_ok_ts"] > 0
    assert MARKER not in r.text and "host:1" not in r.text           # no file contents anywhere
    assert "check_code" in r.json()["acm"]                            # the enrolment view is intact
    await agent.odoo.aclose()


@pytest.mark.parametrize("content", [
    '{"sources":[{"code":"a","kind":"sim","password":"%s",,}]}' % MARKER,
    json.dumps(doc(src("a", kind=MARKER))),
    json.dumps(doc(src("a", poll_ms=MARKER))),
    json.dumps(doc(src(MARKER + " bad code"))),
    json.dumps(doc(src("a", serial=MARKER + " bad serial"))),
], ids=["syntax", "bad_kind", "bad_poll", "bad_code", "bad_serial"])
async def test_ops_state_error_text_does_not_echo_the_file_contents(make_agent, tmp_path, content):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    path.write_text(content)
    await agent.acm_config.poll_once()

    r = client.get("/ops/api/state")

    cfg = r.json()["acm"]["config"]
    assert cfg["state"] == "error" and cfg["error"]
    assert MARKER not in r.text


async def test_ops_state_shows_missing_before_the_file_exists(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path)
    await agent.acm_config.poll_once()

    cfg = client.get("/ops/api/state").json()["acm"]["config"]

    assert cfg["state"] == "missing" and cfg["sources"] == 0 and cfg["rev"] == ""
    await agent.odoo.aclose()


async def test_ops_state_is_behind_the_same_gate(make_agent, tmp_path):
    agent, stub, path, client = acm_app(make_agent, tmp_path, token="sekret")  # secret-allow: test

    assert client.get("/ops/api/state").status_code == 401
    assert client.get("/ops/api/state", headers=basic("sekret")).status_code == 200
    await agent.odoo.aclose()


@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_ops_state_has_no_acm_block_outside_profile_acm(make_agent, profile):
    agent = make_agent(profile)
    app = create_app()
    app.state.agent = agent
    client = TestClient(app)

    r = client.get("/ops/api/state")

    assert r.status_code == 200 and r.json()["acm"] is None
    await agent.odoo.aclose()


async def test_the_ops_page_has_the_reload_button_wired_to_the_post_route():
    import edge_collector.ops_api as ops_api

    assert "reloadAcmConfig()" in ops_api.PAGE
    assert "fetch('/ops/acm/reload', { method: 'POST'" in ops_api.PAGE
    assert "a.config.state" in ops_api.PAGE
    # a 401/421 answer is not JSON: the button must show the HTTP status, not a generic failure
    assert "error: 'HTTP ' + r.status" in ops_api.PAGE
