# -*- coding: utf-8 -*-
"""UI / HTTP-surface tests for the acm enrolment (plan acm-edge-upgrade, step 7b): the read-only
"Odoo V2 enrolment" panel on /setup, the `acm` key of /ops/api/state, drawAcm() of the /ops page
and /healthz. The machine itself is covered by test_acm_enrol.py (its fakes are reused here).

Checked: the panel exists only for profile acm; name/note that Odoo controls are HTML-escaped; the
edge key (and its sha256) never appears on any surface, including after a failed POST /setup
re-render; the check code is shown behind the setup gate and NOT on the public /healthz; both
pages still sit behind _check_setup_auth when EDGE_SETUP_TOKEN is set."""
import html
import re

import pytest
from fastapi.testclient import TestClient

import edge_collector.ops_api as ops_api
import edge_collector.settings_api as settings_api
from edge_collector.app import create_app
from edge_collector.config import settings
from edge_collector.scheduler import EdgeAgent

from test_acm_enrol import (  # noqa: F401  (shared fakes; the fixtures are re-declared below)
    ACT, CONN, GARBAGE, HUB, KEY, KEY_SHA, PEND, PENDING, R, REFUSE, REV, World, _env, _idle_loop,
    acm_logs, anyio_backend, HTTP, log_blob, no_secret)

pytestmark = pytest.mark.anyio

XSS_NAME = '<script>alert(1)</script>"\'&'
XSS_NOTE = "<img src=x onerror=alert(1)>&amp; \"q\" 'q'"


class Rig:
    """EdgeAgent + FastAPI app + (for profile acm) an AcmUplink driven by the fake Odoo."""

    def __init__(self, tmp_path, monkeypatch, profile):
        (tmp_path / "agent").mkdir()
        (tmp_path / "world").mkdir()
        settings.state_dir = tmp_path / "agent"
        settings.uplink_profile = profile
        settings.mqtt_consumer_enabled = False
        settings.main_url = "https://odoo.test"
        monkeypatch.setattr(settings_api, "_ENV_PATH", tmp_path / ".env")
        self.profile = profile
        self.world = World(tmp_path / "world")
        self.agent = EdgeAgent()
        self.up = None
        if profile == "acm":
            self.up = self.world.make()
            self.agent.acm = self.up
        else:
            assert self.agent.acm is None
        self.app = create_app()
        self.app.state.agent = self.agent
        self.client = TestClient(self.app)

    async def enrol(self, *replies):
        """Boot the acm uplink and run the register step (+ `replies` for the first polls)."""
        self.world.hub.push("register", *replies[:1])
        self.world.hub.push("status", *replies[1:])
        await self.up.start()
        await self.world.tick(self.up)
        for _ in replies[1:]:
            await self.world.tick(self.up)

    async def close(self):
        await self.world.close()
        await self.agent.odoo.aclose()


@pytest.fixture
async def make_rig(tmp_path, monkeypatch):
    rigs = []

    def build(profile, sub="r"):
        path = tmp_path / sub
        path.mkdir(exist_ok=True)
        rig = Rig(path, monkeypatch, profile)
        rigs.append(rig)
        return rig

    yield build
    for rig in rigs:
        await rig.close()


def setup_form(client):
    """The form a browser would resubmit: every field of the page + the env fingerprint."""
    page = client.get("/setup").text
    form = {f["key"]: html.unescape(re.search(
        r'id="%s" name="%s" value="([^"]*)"' % (f["key"], f["key"]), page).group(1))
        for f in settings_api._FIELDS}
    form["_env_fingerprint"] = re.search(r'name="_env_fingerprint" value="([^"]*)"', page).group(1)
    return form


def drawacm_source():
    match = re.search(r"function drawAcm\(a\) \{(.*?)\n\}\n", ops_api.PAGE, re.S)
    assert match, "drawAcm not found in the /ops page"
    return match.group(1)


# ======================================================================
# 8. /setup panel
# ======================================================================
@pytest.mark.parametrize("profile", ["pcm", "smt", "acm"])
async def test_setup_shows_the_enrolment_fieldset_only_for_profile_acm(make_rig, profile):
    rig = make_rig(profile)
    if profile == "acm":
        await rig.enrol(PEND)

    page = rig.client.get("/setup").text

    assert ("Odoo V2 enrolment" in page) is (profile == "acm")
    assert ("Check code" in page) is (profile == "acm")
    if profile == "acm":
        assert html.escape(rig.up.identity.check_code) in page


async def test_setup_panel_reflects_the_state_and_escapes_every_value(make_rig):
    rig = make_rig("acm")
    await rig.enrol(R(dict(PENDING, name=XSS_NAME, note=XSS_NOTE)))

    page = rig.client.get("/setup").text

    assert "<script>alert(1)</script>" not in page and "<img src=x" not in page
    assert html.escape(XSS_NAME) in page and html.escape(XSS_NOTE) in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page
    assert "&quot;" in page and "&#x27;" in page and "&amp;amp;" in page
    assert "<li><b>State</b>: <code>pending</code></li>" in page


async def test_setup_panel_escapes_an_error_text_too(make_rig):
    rig = make_rig("acm")
    await rig.enrol(HTTP(500))
    rig.up._error = "<b>x</b>"                              # defence in depth: any future error text

    page = rig.client.get("/setup").text

    assert "<b>x</b>" not in page and "&lt;b&gt;x&lt;/b&gt;" in page


@pytest.mark.parametrize("state,reply", [("pending", PEND), ("active", ACT), ("revoked", REV)])
async def test_setup_panel_shows_the_machine_state(make_rig, state, reply):
    rig = make_rig("acm")
    await rig.enrol(reply)

    page = rig.client.get("/setup").text

    assert "<li><b>State</b>: <code>%s</code></li>" % state in page
    assert KEY not in page and KEY_SHA not in page


# ======================================================================
# /ops/api/state + the /ops page
# ======================================================================
@pytest.mark.parametrize("profile", ["pcm", "smt"])
async def test_ops_state_has_acm_null_for_non_acm_profiles(make_rig, profile):
    rig = make_rig(profile)

    body = rig.client.get("/ops/api/state").json()

    assert "acm" in body and body["acm"] is None


async def test_ops_state_carries_the_view_dict_for_acm(make_rig):
    rig = make_rig("acm")
    await rig.enrol(R(dict(PENDING, name=XSS_NAME, note=XSS_NOTE)))

    resp = rig.client.get("/ops/api/state")

    assert resp.headers["content-type"].startswith("application/json")
    body = dict(resp.json()["acm"])
    cfg_status = body.pop("config")                         # local sources file status (step 9)
    nodes_view = body.pop("nodes")                          # virtual nodes + announce (step 10)
    outbox = body.pop("outbox")                             # measurement rows waiting (step 11)
    hub = body.pop("hub")                                   # hub MQTT connection (step 12a)
    drain = body.pop("drain")                               # outbox drain (step 12b)
    assert body == rig.up.view()
    assert hub == rig.up.hub_view()
    assert set(hub) == {"state", "error", "reconnects", "host", "nodes"}
    assert drain == rig.up.drain_view()
    assert set(drain) == {"inflight_rows", "inflight_age_s", "sent_rows", "sent_batches",
                          "filtered_rows", "unsendable_rows", "forced_reconnects",
                          "replayed_rows", "replayed_batches", "replay_buffer_bytes", "error"}
    assert outbox == rig.agent.acm_rows.view()
    assert set(outbox) == {"batches", "rows", "bytes", "dropped", "oldest_age_s", "pending",
                           "error", "discarded"}
    assert set(cfg_status) == {"state", "error", "sources", "rev", "last_ok_ts"}
    assert nodes_view == rig.up.nodes_view()
    assert resp.json()["acm"]["name"] == XSS_NAME           # raw in JSON; the page uses textContent
    assert resp.json()["acm"]["check_code"] == rig.up.identity.check_code


async def test_ops_page_drawacm_renders_acm_values_with_textcontent_only(make_rig):
    body = drawacm_source()

    assert "textContent" in body
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(",
                   "new Function", "setAttribute", ".src", ".href", "onclick", "onerror"):
        assert banned not in body, banned
    # drawAcm is the only consumer of s.acm, and the static markup carries no Odoo value
    assert ops_api.PAGE.count("s.acm") == 1 and "drawAcm(s.acm)" in ops_api.PAGE
    assert ops_api.PAGE.count("function drawAcm") == 1
    for field in ("a.state", "a.check_code", "a.code", "a.name", "a.error", "a.next_attempt_s",
                  "a.note"):
        assert field in body, field
    rig = make_rig("acm")
    await rig.enrol(R(dict(PENDING, name=XSS_NAME, note=XSS_NOTE)))
    page = rig.client.get("/ops").text
    assert XSS_NAME not in page and "<script>alert(1)</script>" not in page and KEY not in page


async def test_check_code_visible_behind_the_gate_and_absent_from_public_healthz(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    code = rig.up.identity.check_code

    setup_page = rig.client.get("/setup").text
    ops_state = rig.client.get("/ops/api/state").text
    ops_page = rig.client.get("/ops").text
    healthz = rig.client.get("/healthz")

    assert code in setup_page and code in ops_state
    assert "a.check_code" in ops_page and 'id="acmCards"' in ops_page   # the markup that renders it
    assert healthz.status_code == 200
    assert code not in healthz.text
    acm = healthz.json()["acm"]                              # step 16a: counters ride along (pinned in test_acm_drain_replay.py)
    assert (acm["state"], acm["enrol"]) == ("configured", "pending")


# ======================================================================
# 7. secrets on every surface
# ======================================================================
async def test_edge_key_and_hash_never_appear_on_any_http_surface(make_rig, acm_logs):
    rig = make_rig("acm")
    await rig.enrol(PEND, CONN, GARBAGE, REFUSE("invalid key"), ACT, R(dict(
        PENDING, name=XSS_NAME, note=XSS_NOTE)))
    code = rig.up.identity.check_code
    client = rig.client
    form = setup_form(client)
    bodies = {
        "healthz": client.get("/healthz").text,
        "ops/api/state": client.get("/ops/api/state").text,
        "ops": client.get("/ops").text,
        "GET /setup": client.get("/setup").text,
        "GET /setup/activity": client.get("/setup/activity").text,
    }
    # POST /setup: 200 saved, 400 invalid, 403 CSRF, 409 stale fingerprint - all re-render the page
    posts = {                                               # the 200 save last: it moves the fingerprint
        "400": client.post("/setup", data=dict(form, EDGE_ACM_MAX_NODES="0")),
        "403": client.post("/setup", data=dict(form), headers={"origin": "http://evil.example"}),
        "409": client.post("/setup", data=dict(form, _env_fingerprint="stale")),
        "200": client.post("/setup", data=dict(form)),
    }
    assert {k: r.status_code for k, r in posts.items()} == {
        "200": 200, "400": 400, "403": 403, "409": 409}
    for name, resp in posts.items():
        bodies["POST /setup " + name] = resp.text
    # the panel is rendered on every re-render path, with the check code but never the key
    for name in ("GET /setup", "POST /setup 200", "POST /setup 400", "POST /setup 403",
                 "POST /setup 409"):
        assert "Odoo V2 enrolment" in bodies[name] and code in bodies[name], name

    for name, text in bodies.items():
        assert KEY not in text and KEY_SHA not in text, name
    assert no_secret(log_blob(acm_logs))
    assert no_secret(str(rig.up.view())) and no_secret(str(rig.up.status()))
    assert "<script>alert(1)</script>" not in bodies["POST /setup 400"]


async def test_setup_panel_rendered_by_a_failed_post_for_non_acm_profile_is_absent(make_rig):
    rig = make_rig("pcm")
    form = setup_form(rig.client)

    resp = rig.client.post("/setup", data=dict(form, EDGE_ACM_MAX_NODES="0"))

    assert resp.status_code == 400 and "Odoo V2 enrolment" not in resp.text


# ======================================================================
# auth gate
# ======================================================================
@pytest.mark.parametrize("path", ["/setup", "/ops", "/ops/api/state"])
async def test_pages_require_the_setup_auth_gate_when_a_token_is_set(make_rig, path):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    code = rig.up.identity.check_code
    settings.setup_token = "sekret"  # secret-allow: test fixture

    anonymous = rig.client.get(path)
    wrong = rig.client.get(path, auth=("anyuser", "wrong"))
    right = rig.client.get(path, auth=("anyuser", "sekret"))

    assert anonymous.status_code == 401 and "Basic" in anonymous.headers["www-authenticate"]
    assert wrong.status_code == 401
    for denied in (anonymous, wrong):
        assert code not in denied.text and KEY not in denied.text
    assert right.status_code == 200
    if path != "/ops":
        assert code in right.text


async def test_post_setup_requires_the_gate_and_healthz_stays_open(make_rig):
    rig = make_rig("acm")
    await rig.enrol(PEND)
    form = setup_form(rig.client)
    settings.setup_token = "sekret"  # secret-allow: test fixture

    assert rig.client.post("/setup", data=form).status_code == 401
    assert rig.client.get("/healthz").status_code == 200
