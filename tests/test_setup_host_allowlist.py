# -*- coding: utf-8 -*-
"""Tests for the Host-header allow-list on /setup* and /ops* (plan acm-edge-upgrade, step 2).

`EDGE_SETUP_ALLOWED_HOSTS` (settings.setup_allowed_hosts) is opt-in: empty = OFF
(old behaviour). When set, `settings_api._check_host` (called first in
`_check_setup_auth`, BEFORE the token logic, even when the token is empty) reads the
RAW Host header and answers 421 text/plain on a mismatch. It never uses
X-Forwarded-Host or request.url. Guards against DNS rebinding / misrouting, not an ACL.

The tests use a minimal app (settings_api.router + ops_api.router + a fake agent),
no lifespan/EdgeAgent. Missing, duplicate, malformed or non-ASCII Host headers cannot
be sent through httpx, so those cases call the ASGI app directly (`_asgi`)."""
import asyncio
import logging
import random

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import edge_collector.app as app_module
import edge_collector.config as config
import edge_collector.inbound_api as inbound_api
import edge_collector.node_api as node_api
import edge_collector.ops_api as ops_api
import edge_collector.settings_api as settings_api

ALLOWED = "edge.example.com"

GATED_GET = ["/setup", "/setup/api_key", "/setup/activity", "/setup/pcm_requests",
             "/ops", "/ops/api/state"]


# ---------------------------------------------------------------- fakes / helpers
class _FakeConsumer:
    stats = {"connected": True, "messages": 0, "items": 0, "forwarded": 0, "bad": 0,
             "cmd_sent": 0, "cmd_acked": 0, "ts_dropped": 0, "online": {}}
    lamps = {}
    caps = {}
    traffic = []


class _FakeStore:
    def outbox_count(self):
        return 0


class _FakeOdoo:
    def refresh_base_url(self):
        pass


class _FakeAgent:
    def __init__(self):
        self.mqtt_consumer = _FakeConsumer()
        self.store = _FakeStore()
        self.odoo = _FakeOdoo()      # setup_post calls agent.odoo.refresh_base_url()
        self.smt = None


@pytest.fixture()
def app(tmp_path, monkeypatch):
    monkeypatch.setattr(settings_api, "_ENV_PATH", tmp_path / ".env")
    # mỗi test bắt đầu với tập "Host đã log" rỗng (module-level, dùng chung tiến trình)
    monkeypatch.setattr(settings_api, "_HOST_DENIED_LOGGED", set())
    monkeypatch.setattr(settings_api, "_host_denied_state", {"list": None, "reset_at": 0.0})
    application = FastAPI()
    application.include_router(settings_api.router)
    application.include_router(ops_api.router)
    application.state.agent = _FakeAgent()
    return application


@pytest.fixture()
def client(app):
    return TestClient(app)


def _hosts(monkeypatch, value):
    monkeypatch.setattr(config.settings, "setup_allowed_hosts", value)


def _token(monkeypatch, value):
    monkeypatch.setattr(config.settings, "setup_token", value)


def _asgi(application, method, path, headers, body=b""):
    """Call the ASGI app directly with a list of RAW (bytes) headers - allows a missing
    Host, two Hosts, non-ASCII bytes. Returns (status, headers_dict, body_bytes)."""
    sent = []

    async def run():
        scope = {
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
            "method": method, "path": path, "raw_path": path.encode(),
            "query_string": b"", "root_path": "", "scheme": "http",
            "headers": headers, "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
        }
        state = {"sent": False}

        async def receive():
            if state["sent"]:
                return {"type": "http.disconnect"}
            state["sent"] = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            sent.append(message)

        await application(scope, receive, send)

    asyncio.run(run())
    start = next(m for m in sent if m["type"] == "http.response.start")
    payload = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    hdrs = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in start["headers"]}
    return start["status"], hdrs, payload


def _form(hosts):
    """A valid /setup form (the _FIELDS defaults) plus the new Host list."""
    form = {f["key"]: f["default"] for f in settings_api._FIELDS}
    form["EDGE_MAIN_URL"] = "http://odoo-main.local:8069"
    form["EDGE_CODE"] = "EDGE-LINE1"
    form["EDGE_SETUP_ALLOWED_HOSTS"] = hosts
    return form


# ------------------------------------------------------- feature OFF (empty list)
@pytest.mark.parametrize("blank", ["", "   ", " \t "])
def test_blank_list_is_off_any_host_passes(client, monkeypatch, blank):
    _hosts(monkeypatch, blank)

    for host in ("anything.example", "testserver", "evil.com:99999", "a b", "::1"):
        assert client.get("/setup", headers={"host": host}).status_code == 200


def test_blank_list_is_off_weird_raw_hosts_still_pass(app, monkeypatch):
    _hosts(monkeypatch, "")

    for hdrs in ([], [(b"host", b"a"), (b"host", b"b")], [(b"host", b"\xff.com")],
                 [(b"host", b"a/b")], [(b"host", b"")]):
        status, _, _ = _asgi(app, "GET", "/setup", hdrs)
        assert status == 200, hdrs


# ------------------------------------------------------------ match / no match
def test_listed_hostname_passes_other_host_gets_421(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    ok = client.get("/setup", headers={"host": ALLOWED})
    bad = client.get("/setup", headers={"host": "evil.com"})

    assert ok.status_code == 200
    assert bad.status_code == 421


def test_421_is_plain_text_without_auth_challenge(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    resp = client.get("/setup", headers={"host": "evil.com"})

    assert resp.status_code == 421
    assert resp.text == "Misdirected Request"
    assert resp.headers["content-type"].startswith("text/plain")
    assert "www-authenticate" not in resp.headers


def test_421_comes_before_basic_auth_with_empty_token(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "")

    assert client.get("/setup", headers={"host": "evil.com"}).status_code == 421


def test_421_comes_before_basic_auth_with_wrong_or_missing_token(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "sekret")  # secret-allow: test fixture

    no_auth = client.get("/setup", headers={"host": "evil.com"})
    wrong = client.get("/setup", headers={"host": "evil.com"}, auth=("u", "wrong"))
    right = client.get("/setup", headers={"host": "evil.com"}, auth=("u", "sekret"))

    assert (no_auth.status_code, wrong.status_code, right.status_code) == (421, 421, 421)
    assert "www-authenticate" not in no_auth.headers


def test_listed_host_still_goes_through_token_check(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "sekret")  # secret-allow: test fixture
    hdr = {"host": ALLOWED}

    assert client.get("/setup", headers=hdr).status_code == 401
    assert client.get("/setup", headers=hdr, auth=("u", "wrong")).status_code == 401
    assert client.get("/setup", headers=hdr, auth=("u", "sekret")).status_code == 200


def test_ip_entry(client, monkeypatch):
    _hosts(monkeypatch, "192.168.5.190")

    assert client.get("/setup", headers={"host": "192.168.5.190"}).status_code == 200
    assert client.get("/setup", headers={"host": "192.168.5.190:8000"}).status_code == 200
    assert client.get("/setup", headers={"host": "192.168.5.191"}).status_code == 421


def test_cidr_v4_entry_boundaries(client, monkeypatch):
    _hosts(monkeypatch, "192.168.5.0/24, 10.0.0.0/8")

    for ok in ("192.168.5.0", "192.168.5.255", "192.168.5.7:80", "10.255.255.255", "10.0.0.1"):
        assert client.get("/setup", headers={"host": ok}).status_code == 200, ok
    for bad in ("192.168.6.0", "192.168.4.255", "11.0.0.1", "9.255.255.255"):
        assert client.get("/setup", headers={"host": bad}).status_code == 421, bad


def test_cidr_entry_with_host_bits_set_is_normalised(client, monkeypatch):
    _hosts(monkeypatch, "192.168.5.7/24")

    assert client.get("/setup", headers={"host": "192.168.5.200"}).status_code == 200
    assert client.get("/setup", headers={"host": "192.168.6.7"}).status_code == 421


def test_ipv6_literal_listed_and_bracketed_entry(client, monkeypatch):
    _hosts(monkeypatch, "[2001:db8::5], 2001:db8:1::/48")

    for ok in ("[2001:db8::5]", "[2001:db8::5]:8000", "[2001:0DB8:0:0:0:0:0:5]:80",
               "[2001:db8:1::abcd]"):
        assert client.get("/setup", headers={"host": ok}).status_code == 200, ok
    for bad in ("[2001:db8::6]", "[2001:db8:2::1]", "2001:db8::5"):
        assert client.get("/setup", headers={"host": bad}).status_code == 421, bad


def test_ipv6_loopback_with_port_allowed_when_list_active(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    assert client.get("/setup", headers={"host": "[::1]:8000"}).status_code == 200
    assert client.get("/setup", headers={"host": "[::1]"}).status_code == 200


def test_address_family_mismatch_never_matches(client, monkeypatch):
    _hosts(monkeypatch, "0.0.0.0/0")
    v4_all = client.get("/setup", headers={"host": "[2001:db8::5]"}).status_code
    _hosts(monkeypatch, "::/0")
    v6_all = client.get("/setup", headers={"host": "10.0.0.5"}).status_code
    _hosts(monkeypatch, "10.0.0.0/8")
    mapped = client.get("/setup", headers={"host": "[::ffff:10.0.0.5]"}).status_code

    assert (v4_all, v6_all, mapped) == (421, 421, 421)


def test_port_is_ignored(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    for port in ("", ":80", ":8000", ":65535", ":0"):
        assert client.get("/setup", headers={"host": ALLOWED + port}).status_code == 200, port


def test_hostname_match_is_case_insensitive_on_both_sides(client, monkeypatch):
    _hosts(monkeypatch, "Edge.EXAMPLE.com")

    assert client.get("/setup", headers={"host": "EDGE.example.COM"}).status_code == 200
    assert client.get("/setup", headers={"host": "edge.example.com"}).status_code == 200


def test_trailing_dot_stripped_on_both_sides(client, monkeypatch):
    _hosts(monkeypatch, "edge.example.com.")

    assert client.get("/setup", headers={"host": "edge.example.com."}).status_code == 200
    assert client.get("/setup", headers={"host": "edge.example.com"}).status_code == 200
    # only ONE trailing dot is stripped
    assert client.get("/setup", headers={"host": "edge.example.com.."}).status_code == 421


def test_entry_is_exact_hostname_not_suffix_or_prefix(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    for bad in ("evil.edge.example.com", "edge.example.com.evil.com", "example.com",
                "xedge.example.com"):
        assert client.get("/setup", headers={"host": bad}).status_code == 421, bad


def test_localhost_name_not_auto_allowed_but_loopback_ips_are(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    assert client.get("/setup", headers={"host": "localhost"}).status_code == 421
    assert client.get("/setup", headers={"host": "localhost:8000"}).status_code == 421
    for ok in ("127.0.0.1", "127.0.0.1:8000", "127.0.0.2", "127.255.255.254", "[::1]:8000"):
        assert client.get("/setup", headers={"host": ok}).status_code == 200, ok


def test_localhost_name_allowed_when_listed(client, monkeypatch):
    _hosts(monkeypatch, "localhost")

    assert client.get("/setup", headers={"host": "localhost:8000"}).status_code == 200


def test_x_forwarded_host_is_ignored(client, monkeypatch):
    _hosts(monkeypatch, "allowed.example")

    spoof = client.get("/setup", headers={"host": "evil.com",
                                          "x-forwarded-host": "allowed.example"})
    legit = client.get("/setup", headers={"host": "allowed.example",
                                          "x-forwarded-host": "evil.com"})

    assert spoof.status_code == 421
    assert legit.status_code == 200


@pytest.mark.parametrize("host", ["2130706433", "0x7f.1", "127.1", "017700000001",
                                  "0177.0.0.1", "2130706433."])
def test_numeric_loopback_aliases_are_plain_unlisted_hostnames(client, monkeypatch, host):
    _hosts(monkeypatch, ALLOWED)

    assert client.get("/setup", headers={"host": host}).status_code == 421


def test_numeric_alias_passes_only_if_listed_literally_as_a_name(client, monkeypatch):
    _hosts(monkeypatch, "2130706433")

    assert client.get("/setup", headers={"host": "2130706433"}).status_code == 200
    assert client.get("/setup", headers={"host": "127.0.0.2"}).status_code == 200  # loopback
    assert client.get("/setup", headers={"host": "8.8.8.8"}).status_code == 421


def test_bad_entries_only_ever_narrow_the_list(client, monkeypatch):
    _hosts(monkeypatch, "evil.com:8000, a/b, 10.0.0.0/33")  # every entry is invalid

    assert client.get("/setup", headers={"host": "evil.com"}).status_code == 421
    assert client.get("/setup", headers={"host": "10.0.0.1"}).status_code == 421
    assert client.get("/setup", headers={"host": "127.0.0.1"}).status_code == 200  # loopback


# -------------------------------------------------- Host missing / duplicate / malformed
MALFORMED = [b"a b", b"evil.com:abc", b"evil.com:99999", b":80", b"a/b", b"user@evil.com",
             b"\xff.com", "évil.com".encode("utf-8"), b"", b"evil.com:", b"evil.com:80:80",
             b"[::1", b"[::1]x", b"::1", b"[10.0.0.5]", b"[fe80::1%eth0]", b"-a.com",
             b"a..b", b"x" * 400, b"evil.com\t"]


def test_missing_host_header_denied(app, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    status, hdrs, body = _asgi(app, "GET", "/setup", [])

    assert status == 421
    assert body == b"Misdirected Request"


def test_two_host_headers_denied_even_if_both_acceptable(app, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    for pair in ([(b"host", ALLOWED.encode()), (b"host", ALLOWED.encode())],
                 [(b"host", ALLOWED.encode()), (b"host", b"evil.com")],
                 [(b"host", b"evil.com"), (b"host", ALLOWED.encode())],
                 [(b"host", b"127.0.0.1"), (b"host", b"127.0.0.1")]):
        assert _asgi(app, "GET", "/setup", pair)[0] == 421, pair


def test_two_host_headers_via_testclient_denied(client, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    resp = client.get("/setup", headers=[("host", ALLOWED), ("host", ALLOWED)])

    assert resp.status_code == 421


def test_single_host_header_raw_asgi_allowed_control(app, monkeypatch):
    """Control for the denial cases above: same raw ASGI path, a correct Host -> 200."""
    _hosts(monkeypatch, ALLOWED)

    assert _asgi(app, "GET", "/setup", [(b"host", ALLOWED.encode())])[0] == 200


@pytest.mark.parametrize("raw", MALFORMED)
def test_malformed_host_denied_when_list_active(app, monkeypatch, raw):
    _hosts(monkeypatch, ALLOWED + ",127.0.0.0/8")

    status, _, _ = _asgi(app, "GET", "/setup", [(b"host", raw)])

    assert status == 421


@pytest.mark.parametrize("raw", MALFORMED)
def test_malformed_host_denied_before_token_on_ops_and_post(app, monkeypatch, raw):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "sekret")  # secret-allow: test fixture

    assert _asgi(app, "GET", "/ops", [(b"host", raw)])[0] == 421
    assert _asgi(app, "POST", "/setup", [(b"host", raw)])[0] == 421


# --------------------------------------------------------------- route coverage
@pytest.mark.parametrize("path", GATED_GET)
def test_every_gated_get_route_denies_bad_host_and_serves_good_host(client, monkeypatch, path):
    _hosts(monkeypatch, ALLOWED)

    bad = client.get(path, headers={"host": "evil.com"})
    good = client.get(path, headers={"host": ALLOWED})

    assert bad.status_code == 421, path
    assert good.status_code == 200, path


@pytest.mark.parametrize("path", GATED_GET)
def test_every_gated_get_route_checks_host_before_token(client, monkeypatch, path):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "sekret")  # secret-allow: test fixture

    assert client.get(path, headers={"host": "evil.com"}).status_code == 421
    assert client.get(path, headers={"host": ALLOWED}).status_code == 401
    assert client.get(path, headers={"host": ALLOWED}, auth=("u", "sekret")).status_code == 200


def test_post_setup_denied_on_bad_host_and_env_not_written(client, tmp_path, monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    resp = client.post("/setup", data=_form(ALLOWED), headers={"host": "evil.com"})

    assert resp.status_code == 421
    assert not (tmp_path / ".env").exists()


def test_get_setup_renders_the_allowed_hosts_field(client):
    resp = client.get("/setup")

    assert 'id="EDGE_SETUP_ALLOWED_HOSTS"' in resp.text


# ------------------------------------ not affecting /node, /api, "/", the real app
def test_node_and_inbound_routes_unaffected_by_active_list(monkeypatch):
    _hosts(monkeypatch, ALLOWED)

    class _Mgr:
        def cached_node_api_key(self, serial):
            return None

        def touch_node(self, serial):
            pass

    plain = FastAPI()
    plain.include_router(node_api.router)
    plain.include_router(inbound_api.router)
    plain.state.manager = _Mgr()
    plain.state.agent = _FakeAgent()
    client = TestClient(plain, raise_server_exceptions=False)
    bad = {"host": "evil.com"}

    hello = client.post("/node/v1/hello", headers={**bad, "X-Device-Serial": "NODE1"})
    api = client.post("/api/command", headers=bad, json={})

    assert hello.status_code == 200 and hello.json().get("ok") is True
    assert api.status_code == 401          # rejected by _require_downlink_auth, NOT 421


def test_real_create_app_gates_setup_and_ops_but_not_root(monkeypatch):
    _hosts(monkeypatch, ALLOWED)
    client = TestClient(app_module.app)   # no `with` -> lifespan does not run

    root = client.get("/", headers={"host": "evil.com"}, follow_redirects=False)
    setup = client.get("/setup", headers={"host": "evil.com"})
    ops = client.get("/ops", headers={"host": "evil.com"})

    assert root.status_code == 307
    assert setup.status_code == 421
    assert ops.status_code == 421


# ---------------------------------------------------------------- _validate
def test_validate_rejects_bad_entries():
    for bad in ("evil.com:8000", "10.0.0.0/33", "a/b", "http://x.com", "a b/c", "x@y"):
        errors = settings_api._validate({"EDGE_MAIN_URL": "http://o:8069",
                                         "EDGE_SETUP_ALLOWED_HOSTS": bad})
        assert "EDGE_SETUP_ALLOWED_HOSTS" in errors, bad


def test_validate_accepts_good_entries_and_blank():
    for ok in ("", "  ", "edge.example.com",
               "edge.example.com, 192.168.5.190, 10.0.0.0/8, [2001:db8::/32], ::1, host_1.lan"):
        errors = settings_api._validate({"EDGE_MAIN_URL": "http://o:8069",
                                         "EDGE_SETUP_ALLOWED_HOSTS": ok})
        assert "EDGE_SETUP_ALLOWED_HOSTS" not in errors, ok


def test_post_setup_rejects_invalid_list_with_400_and_does_not_write(client, tmp_path):
    resp = client.post("/setup", data=_form("evil.com:8000"))

    assert resp.status_code == 400
    assert "Not a hostname, IP or CIDR" in resp.text
    assert not (tmp_path / ".env").exists()


# --------------------------------------------------------------- save-time guard
def test_save_guard_refuses_list_excluding_own_host(client, tmp_path):
    before = config.settings.setup_allowed_hosts

    resp = client.post("/setup", data=_form("other.example"), headers={"host": ALLOWED})

    assert resp.status_code == 400
    assert "lock out" in resp.text
    assert not (tmp_path / ".env").exists()
    assert config.settings.setup_allowed_hosts == before


def test_save_guard_allows_list_including_own_host_and_hot_reloads_in_place(client, tmp_path):
    settings_obj = config.settings
    assert settings_api.settings is settings_obj

    resp = client.post("/setup", data=_form(ALLOWED + ", 10.0.0.0/8"), headers={"host": ALLOWED})

    assert resp.status_code == 200
    assert "EDGE_SETUP_ALLOWED_HOSTS" in (tmp_path / ".env").read_text()
    assert config.settings is settings_obj                     # edited IN PLACE, not a new object
    assert config.settings.setup_allowed_hosts == ALLOWED + ", 10.0.0.0/8"
    # takes effect immediately, no restart needed
    assert client.get("/setup", headers={"host": "evil.com"}).status_code == 421
    assert client.get("/setup", headers={"host": ALLOWED}).status_code == 200


def test_save_guard_accepts_loopback_host_even_if_not_listed(client, tmp_path):
    resp = client.post("/setup", data=_form("other.example"), headers={"host": "127.0.0.1:8000"})

    assert resp.status_code == 200
    assert config.settings.setup_allowed_hosts == "other.example"


def test_save_guard_accepts_matching_cidr_for_ip_host(client):
    resp = client.post("/setup", data=_form("192.168.5.0/24"), headers={"host": "192.168.5.9:8000"})

    assert resp.status_code == 200


def test_save_guard_blank_list_always_saves(client, tmp_path, monkeypatch):
    _hosts(monkeypatch, ALLOWED)       # list is active, request comes from a valid Host

    resp = client.post("/setup", data=_form(""), headers={"host": ALLOWED})

    assert resp.status_code == 200
    assert config.settings.setup_allowed_hosts == ""
    assert client.get("/setup", headers={"host": "evil.com"}).status_code == 200  # now OFF


def test_save_guard_two_host_headers_cannot_pass(client, tmp_path):
    resp = client.post("/setup", data=_form(ALLOWED),
                       headers=[("host", ALLOWED), ("host", ALLOWED)])

    assert resp.status_code == 400
    assert "lock out" in resp.text
    assert not (tmp_path / ".env").exists()


# --------------------------------------------------------------------- logging
def test_421_logged_once_per_distinct_host_without_secrets(client, monkeypatch, caplog):
    _hosts(monkeypatch, ALLOWED)
    _token(monkeypatch, "tok-s3cret-value")  # secret-allow: test fixture

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        for _ in range(3):
            client.get("/setup", headers={"host": "evil.com"}, auth=("u", "pw-hunter2"))
        client.get("/ops", headers={"host": "evil.com"})
        client.get("/setup", headers={"host": "other.evil"})

    records = [r for r in caplog.records if r.name == "edge.setup"]
    assert len(records) == 2
    assert "evil.com" in records[0].getMessage()
    assert "other.evil" in records[1].getMessage()
    assert "421" in records[0].getMessage()
    assert "tok-s3cret-value" not in caplog.text
    assert "pw-hunter2" not in caplog.text
    assert "Basic" not in caplog.text


def test_allowed_host_is_not_logged(client, monkeypatch, caplog):
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        client.get("/setup", headers={"host": ALLOWED})

    assert [r for r in caplog.records if r.name == "edge.setup"] == []


def test_log_set_is_bounded(client, monkeypatch, caplog):
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        for i in range(settings_api._HOST_DENIED_LOGGED_MAX + 10):
            client.get("/setup", headers={"host": "h%d.evil" % i})

    records = [r for r in caplog.records if r.name == "edge.setup"]
    assert len(records) == settings_api._HOST_DENIED_LOGGED_MAX
    assert len(settings_api._HOST_DENIED_LOGGED) == settings_api._HOST_DENIED_LOGGED_MAX


def test_log_line_cannot_be_forged_through_host_header(app, monkeypatch, caplog):
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _asgi(app, "GET", "/setup", [(b"host", b"evil\r\nWARNING fake line")])

    msg = [r for r in caplog.records if r.name == "edge.setup"][0].getMessage()
    assert "\n" not in msg and "\r" not in msg


# ------------------------------------------------------------------ banner
def test_banner_shown_when_token_and_list_both_empty(client, monkeypatch):
    _token(monkeypatch, "")
    _hosts(monkeypatch, "")

    resp = client.get("/setup")

    assert 'class="notice warn"' in resp.text
    assert "Anyone who can reach this port" in resp.text


def test_banner_hidden_when_token_set(client, monkeypatch):
    _token(monkeypatch, "sekret")  # secret-allow: test fixture
    _hosts(monkeypatch, "")

    resp = client.get("/setup", auth=("u", "sekret"))

    assert resp.status_code == 200
    assert 'class="notice warn"' not in resp.text


def test_banner_hidden_when_list_set(client, monkeypatch):
    _token(monkeypatch, "")
    _hosts(monkeypatch, ALLOWED)

    resp = client.get("/setup", headers={"host": ALLOWED})

    assert resp.status_code == 200
    assert 'class="notice warn"' not in resp.text


def test_banner_shown_when_list_is_only_whitespace(client, monkeypatch):
    _token(monkeypatch, "")
    _hosts(monkeypatch, "   ")

    assert 'class="notice warn"' in client.get("/setup").text


# ------------------------------------------------- unit: parse / allowed / fuzz
@pytest.mark.parametrize("raw,expected", [
    ("example.com", "example.com"),
    ("Example.COM:8000", "example.com"),
    ("example.com.", "example.com"),
    ("example.com.:80", "example.com"),
    ("example.com..", None),
    ("a_b.lan", "a_b.lan"),
    ("10.0.0.5:80", "10.0.0.5"),
    ("10.0.0.5.", "10.0.0.5"),
    ("127.1", "127.1"),
    ("2130706433", "2130706433"),
    ("[::1]:8000", "::1"),
    ("[::1]", "::1"),
    ("[2001:DB8::5]", "2001:db8::5"),
    ("[2001:0db8:0:0:0:0:0:5]:80", "2001:db8::5"),
    ("::1", None),
    ("[10.0.0.5]", None),
    ("[::1]:99999", None),
    ("[::1", None),
    ("[fe80::1%eth0]", None),
    ("a b", None), ("evil.com:abc", None), ("evil.com:99999", None), (":80", None),
    ("evil.com:", None), ("a/b", None), ("user@evil.com", None), ("évil.com", None),
    ("١٢٣.com", None), ("-a.com", None), ("a..b", None), ("", None), (None, None),
    ("x" * 301, None), (("a" * 63 + ".") * 5 + "com", None),
])
def test_parse_host_header_table(raw, expected):
    assert settings_api._parse_host_header(raw) == expected


def test_host_allowed_matrix():
    lst = "edge.example.com, 192.168.5.0/24 [2001:db8::5]"
    allowed = settings_api._host_allowed

    assert allowed("edge.example.com", lst)
    assert allowed("192.168.5.77", lst)
    assert allowed("2001:db8::5", lst)
    assert allowed("127.0.0.1", lst) and allowed("::1", lst)
    assert not allowed(None, lst)
    assert not allowed("other.example.com", lst)
    assert not allowed("192.168.6.1", lst)
    assert not allowed("localhost", lst)


_ODD = ["", " ", "\x00", "\n", "\r\n", "[", "]", "[]", "[]:", "[:]", "[::]:", ":", "::", ":::",
        "...", ".", "a.", ".a", "%", "%00", "\\", "/", "//", "@", "a@b@c", "é", "\ud800",
        "\U0001f600", "٣", "0x", "0x7f.0.0.1", "1e3", "1_000", "+1", "-1", " 1", "1 ",
        "[::1]:", "[::1]:-1", "[::1]:+1", "[::1]: 80", "[::1]\n", "host:٣٠",
        "a" * 1000, "[" + ":" * 500 + "]", "1." * 200, "::ffff:1.2.3.4", "[::ffff:1.2.3.4]",
        "256.256.256.256", "1.2.3", "1.2.3.4.5", "0.0.0.0", "255.255.255.255", "[::]",
        "[0:0:0:0:0:0:0:1]", "[::1%1]", "host\x7f", "ho\tst", "HOST:0080"]


def test_parse_and_allowed_never_raise_on_odd_strings():
    for raw in _ODD:
        parsed = settings_api._parse_host_header(raw)
        assert parsed is None or (isinstance(parsed, str) and parsed == parsed.lower())
        assert isinstance(settings_api._host_allowed(parsed, ALLOWED + ",10.0.0.0/8"), bool)
        settings_api._parse_allowed_hosts(raw)         # a junk list must not raise either


def test_deterministic_fuzz_never_raises_and_only_listed_or_loopback_pass():
    rng = random.Random(20261212)
    alphabet = list("abcxyz019.-_:[]%/@ \t\\") + ["é", "٣", "\x00", "..", "::", "0x", ":80"]
    lst = "good.example, 10.0.0.0/8, 2001:db8::5"
    for _ in range(3000):
        raw = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 24)))
        parsed = settings_api._parse_host_header(raw)
        if parsed is not None:
            assert parsed.isascii()
        ok = settings_api._host_allowed(parsed, lst)
        assert isinstance(ok, bool)
        if ok:
            import ipaddress
            try:
                ip = ipaddress.ip_address(parsed)
            except ValueError:
                assert parsed == "good.example", raw
            else:
                assert ip.is_loopback or ip in ipaddress.ip_network("10.0.0.0/8") \
                    or ip == ipaddress.ip_address("2001:db8::5"), raw
        # a junk list must not raise either
        settings_api._parse_allowed_hosts(raw + "," + raw)


# ------------------------------------------- round 2: fullmatch (newline smuggling)
@pytest.mark.parametrize("raw", ["example.com\n:80", "example.com\r:80", "a.com\n.evil",
                                 "example.com:8\n0", "[::1]\n:80", "a.com\n\n:80",
                                 "10.0.0.5\n:80"])
def test_parse_host_header_rejects_newline_before_the_port_or_inside(raw):
    # `$` in re.match matches before a final "\n", so "example.com\n" (after partition(":"))
    # used to slip through _HOST_NAME_RE; fullmatch must reject it.
    assert settings_api._parse_host_header(raw) is None


def test_parse_host_header_strips_edge_whitespace_like_http_ows():
    # Whitespace/newlines at BOTH ENDS of the value are stripped (like HTTP OWS) - current
    # behaviour, not a hole: the stripped value must still match the list.
    assert settings_api._parse_host_header("example.com\n") == "example.com"
    assert settings_api._parse_host_header(" example.com:80\n") == "example.com"


def test_header_with_newline_before_port_denied_end_to_end(app, monkeypatch):
    _hosts(monkeypatch, "a.com")

    assert _asgi(app, "GET", "/setup", [(b"host", b"a.com\n:80")])[0] == 421
    assert _asgi(app, "GET", "/setup", [(b"host", b"a.com:80")])[0] == 200


# --------------------------------- round 2: log-once set rotation (list change / window)
class _Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def time(self):
        return self.t


def _clock(monkeypatch):
    clock = _Clock()
    monkeypatch.setattr(settings_api, "time", clock)   # only .time() of the `time` module is used here
    return clock


def _warnings(caplog):
    return [r for r in caplog.records if r.name == "edge.setup"]


def test_same_host_logged_again_after_list_change(client, monkeypatch, caplog):
    _clock(monkeypatch)
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        client.get("/setup", headers={"host": "evil.com"})
        client.get("/setup", headers={"host": "evil.com"})
        assert len(_warnings(caplog)) == 1
        _hosts(monkeypatch, ALLOWED + ", other.example")
        client.get("/setup", headers={"host": "evil.com"})
        client.get("/setup", headers={"host": "evil.com"})

    assert len(_warnings(caplog)) == 2


def test_no_spam_inside_window_and_relog_after_window(client, monkeypatch, caplog):
    clock = _clock(monkeypatch)
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        client.get("/setup", headers={"host": "evil.com"})
        clock.t += settings_api._HOST_DENIED_LOG_WINDOW_S - 1
        client.get("/setup", headers={"host": "evil.com"})
        assert len(_warnings(caplog)) == 1
        clock.t += 2                                   # window elapsed
        client.get("/setup", headers={"host": "evil.com"})
        client.get("/setup", headers={"host": "evil.com"})

    assert len(_warnings(caplog)) == 2


def test_window_reset_via_state_reset_at(client, monkeypatch, caplog):
    _clock(monkeypatch)
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        client.get("/setup", headers={"host": "evil.com"})
        settings_api._host_denied_state["reset_at"] = 0
        client.get("/setup", headers={"host": "evil.com"})

    assert len(_warnings(caplog)) == 2


def test_log_bound_holds_within_window_and_resets_after_it(client, monkeypatch, caplog):
    clock = _clock(monkeypatch)
    _hosts(monkeypatch, ALLOWED)
    cap = settings_api._HOST_DENIED_LOGGED_MAX

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        for i in range(cap + 10):
            client.get("/setup", headers={"host": "h%d.evil" % i})
        assert len(_warnings(caplog)) == cap
        assert len(settings_api._HOST_DENIED_LOGGED) == cap
        clock.t += settings_api._HOST_DENIED_LOG_WINDOW_S + 1
        client.get("/setup", headers={"host": "late.evil"})      # previously blocked by the cap

    assert len(_warnings(caplog)) == cap + 1
    assert len(settings_api._HOST_DENIED_LOGGED) == 1


def test_state_tracks_current_list(client, monkeypatch):
    clock = _clock(monkeypatch)
    _hosts(monkeypatch, ALLOWED)

    client.get("/setup", headers={"host": "evil.com"})

    assert settings_api._host_denied_state["list"] == ALLOWED
    assert (settings_api._host_denied_state["reset_at"]
            == clock.t + settings_api._HOST_DENIED_LOG_WINDOW_S)


# ------------------------------------- round 2: lifespan startup warnings (cheap fakes)
class _LifeAgent:
    def __init__(self):
        self.manager = object()
        self.store = object()
        self.started = self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True


def _run_lifespan(monkeypatch):
    monkeypatch.setattr(app_module, "EdgeAgent", _LifeAgent)
    monkeypatch.setattr(app_module, "_configure_logging", lambda: None)
    holder = FastAPI()

    async def go():
        async with app_module.lifespan(holder):
            pass

    asyncio.run(go())
    return holder


def _startup_msgs(caplog):
    return [r.getMessage() for r in caplog.records if r.name == "edge.setup"]


def test_lifespan_runs_with_fake_agent(monkeypatch):
    _token(monkeypatch, "")
    _hosts(monkeypatch, "")

    holder = _run_lifespan(monkeypatch)

    assert holder.state.agent.started and holder.state.agent.stopped


def test_lifespan_warns_when_token_and_list_both_empty(monkeypatch, caplog):
    _token(monkeypatch, "")
    _hosts(monkeypatch, "  ")

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _run_lifespan(monkeypatch)

    msgs = _startup_msgs(caplog)
    assert len(msgs) == 1
    assert "EDGE_SETUP_TOKEN and EDGE_SETUP_ALLOWED_HOSTS are both empty" in msgs[0]


def test_lifespan_silent_when_token_set_and_list_valid(monkeypatch, caplog):
    _token(monkeypatch, "sekret")  # secret-allow: test fixture
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _run_lifespan(monkeypatch)

    assert _startup_msgs(caplog) == []


def test_lifespan_silent_when_only_list_valid(monkeypatch, caplog):
    _token(monkeypatch, "")
    _hosts(monkeypatch, ALLOWED)

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _run_lifespan(monkeypatch)

    assert _startup_msgs(caplog) == []


def test_lifespan_warns_about_invalid_entries_but_not_the_empty_warning(monkeypatch, caplog):
    _token(monkeypatch, "sekret")  # secret-allow: test fixture
    _hosts(monkeypatch, "good.example, evil.com:8000, a/b")

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _run_lifespan(monkeypatch)

    msgs = _startup_msgs(caplog)
    assert len(msgs) == 1
    assert "has invalid entries that are ignored" in msgs[0]
    assert "evil.com:8000" in msgs[0] and "a/b" in msgs[0]
    assert "good.example" not in msgs[0]
    assert "sekret" not in caplog.text


def test_lifespan_only_invalid_entries_and_no_token_emits_just_the_invalid_warning(
        monkeypatch, caplog):
    # a list of only invalid entries is still non-empty after strip -> the "both empty"
    # warning does not fire
    _token(monkeypatch, "")
    _hosts(monkeypatch, "a/b")

    with caplog.at_level(logging.WARNING, logger="edge.setup"):
        _run_lifespan(monkeypatch)

    msgs = _startup_msgs(caplog)
    assert len(msgs) == 1 and "invalid entries" in msgs[0]


# ------------------------------------------- round 2: localhost wording of the guard
def test_save_guard_message_says_localhost_name_is_not_allowed(client):
    resp = client.post("/setup", data=_form("other.example"), headers={"host": "localhost:8000"})

    assert resp.status_code == 400
    assert "lock out" in resp.text
    assert "name localhost is not" in resp.text
    assert "127.0.0.0/8" in resp.text


def test_hint_mentions_localhost_name_is_not_allowed():
    field = next(f for f in settings_api._FIELDS if f["key"] == "EDGE_SETUP_ALLOWED_HOSTS")

    assert "NOT the name localhost" in field["hint"]
