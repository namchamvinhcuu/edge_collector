# -*- coding: utf-8 -*-
"""Tests for the hub connection layer of profile acm (plan acm-edge-upgrade, step 12a): `AcmHub`
(edge_collector/acm_hub.py) - one paho client `edge-<code>`, own network thread, QoS1 discipline.

Three kinds of client are used, never a socket (conftest._no_real_network turns a real one red):
  * `FakeClient`     - injected through `client_factory`; records every call with the thread that made
                       it, its connect/reconnect/loop are scripted (sections A, B, D);
  * the REAL paho `Client` 1.6.1, built by `hub._make_client()` and NEVER connected - paho keeps a
    QoS1 message in `_out_messages` while there is no socket (precedent: tests/test_mqtt_consumer.py
    "pcm-edge-hardening"), which is exactly the state the hub's discipline is about (section C);
  * the thread loop of section D is the hub's own (`start()`), driven by the scripted fake.

Every real thread is joined by the `hubs` fixture; every wait is bounded."""
import asyncio
import json
import logging
import random
import ssl
import threading
import time
import types
from collections import Counter, deque

import paho.mqtt.client as mqtt
import pytest

import edge_collector.acm_hub as acm_hub
from edge_collector.acm_hub import (
    BACKOFF_CAP_S, BUSY, CODE_RE, DOWN_MAX_BYTES, DUP, ERROR, FULL, KEEPALIVE_S, OFFLINE, SENT,
    STATUS_CONNECTED, STATUS_CONNECTING, STATUS_ERROR, STATUS_REFUSED, AcmHub, backoff_delay,
    birth_payload, claim_payload, node_topic, parse_hub_url, topics, valid_node_serial)

CODE = "line_01"
KEY = "K3Y-s3cret-" + "a1b2c3d4" * 8
URL = "wss://hub.example.test/hub/mqtt"
WAIT_S = 4.0


@pytest.fixture
def anyio_backend():
    return "asyncio"


def wait_for(pred, timeout=WAIT_S, what="condition"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return
        time.sleep(0.005)
    raise AssertionError("timed out waiting for %s" % what)


# ----------------------------------------------------------------------
# fakes
# ----------------------------------------------------------------------
_NET_CALLS = ("connect", "reconnect", "disconnect", "loop_start", "loop_forever", "loop_stop")


class Info:
    def __init__(self, rc, mid, published=True):
        self.rc, self.mid, self._published = rc, mid, published

    def is_published(self):
        return self._published


class FakeClient:
    """Stands in for paho.mqtt.client.Client. `calls` = [(name, thread ident)] for every method the
    hub may call; connect/reconnect raise what `*_script` holds, `loop` runs the next step of
    `loop_script` (a callable taking the client and returning the rc) else idles ~5 ms."""

    def __init__(self):
        self.kwargs = None
        self.calls = []
        self.username = self.ws_path = self.will = self.inflight = self.queue_cap = None
        self._thread = None                 # paho's network-thread owner slot (the hub sets it)
        self.tls_calls = 0
        self.connect_args = []
        self.connect_script, self.reconnect_script = deque(), deque()
        self.loop_script = deque()
        self.published = []                 # (topic, payload, qos, retain)
        self.subscribed = []
        self.publish_rc = deque()
        self.publish_exc = None
        self.subscribe_exc = None
        self.next_mid = 1
        self.auto_published = True          # Info.is_published() of a publish
        self.on_publish_hook = None         # callable(client, mid) run inside publish() (before return)
        self.on_connect = self.on_disconnect = self.on_publish = self.on_message = None

    # --- construction by the hub --------------------------------------
    def build(self, **kwargs):
        self.kwargs = kwargs
        return self

    def username_pw_set(self, user, password=None):
        self.username = (user, password)

    def tls_set(self, *args, **kwargs):
        self.tls_calls += 1

    def ws_set_options(self, path="/mqtt", headers=None):
        self.ws_path = path

    def will_set(self, topic, payload=None, qos=0, retain=False):
        self.will = (topic, payload, qos, retain)

    def max_inflight_messages_set(self, n):
        self.inflight = n

    def max_queued_messages_set(self, n):
        self.queue_cap = n

    # --- the network thread -------------------------------------------
    def _rec(self, name):
        self.calls.append((name, threading.get_ident()))

    def names(self):
        """The connection-management calls only (what the network thread does)."""
        return [n for n, _ in self.calls if n in _NET_CALLS]

    def all_names(self):
        return [n for n, _ in self.calls if n != "loop"]

    def threads_of(self, *names):
        return {t for n, t in self.calls if n in names}

    def connect(self, host, port=1883, keepalive=60):
        self._rec("connect")
        self.connect_args.append((host, port, keepalive))
        exc = self.connect_script.popleft() if self.connect_script else None
        if exc is not None:
            raise exc
        return 0

    def reconnect(self):
        self._rec("reconnect")
        exc = self.reconnect_script.popleft() if self.reconnect_script else None
        if exc is not None:
            raise exc
        return 0

    def loop(self, timeout=1.0):
        self._rec("loop")
        if self.loop_script:
            return self.loop_script.popleft()(self)
        time.sleep(0.005)
        return mqtt.MQTT_ERR_SUCCESS

    def disconnect(self):
        self._rec("disconnect")
        return 0

    def loop_start(self):
        self._rec("loop_start")
        raise AssertionError("the hub must never use paho's own thread")

    def loop_forever(self, *args, **kwargs):
        self._rec("loop_forever")
        raise AssertionError("the hub must never use loop_forever")

    def loop_stop(self, *args, **kwargs):
        self._rec("loop_stop")
        raise AssertionError("the hub must never use loop_stop")

    # --- called from any thread ---------------------------------------
    def publish(self, topic, payload=None, qos=0, retain=False):
        self._rec("publish")
        if self.publish_exc is not None:
            raise self.publish_exc
        mid = self.next_mid
        self.next_mid += 1
        self.published.append((topic, payload, qos, retain))
        rc = self.publish_rc.popleft() if self.publish_rc else mqtt.MQTT_ERR_SUCCESS
        if self.on_publish_hook is not None:
            self.on_publish_hook(self, mid)
        return Info(rc, mid, self.auto_published)

    def subscribe(self, topic, qos=0):
        self._rec("subscribe")
        if self.subscribe_exc is not None:
            raise self.subscribe_exc
        self.subscribed.append((topic, qos))
        return (0, 1)

    # --- what paho would deliver --------------------------------------
    def ack(self, mid):
        self.on_publish(self, None, mid)

    def deliver_connack(self, rc=0):
        self.on_connect(self, None, {}, rc)


def connack(rc=0, ret=None):
    """A loop() step that delivers CONNACK `rc` on the network thread."""
    def step(client):
        client.deliver_connack(rc)
        if ret is not None:
            return ret
        return mqtt.MQTT_ERR_CONN_REFUSED if rc else mqtt.MQTT_ERR_SUCCESS
    return step


def lost(rc=mqtt.MQTT_ERR_CONN_LOST):
    return lambda client: rc


@pytest.fixture
def hubs():
    made = []

    def make(client=None, code=CODE, key=KEY, url=URL, loop=None, **kw):
        client = client or FakeClient()
        hub = AcmHub(code, key, url, loop, client_factory=lambda **kwargs: client.build(**kwargs),
                     **kw)
        made.append(hub)
        return hub, client

    yield make
    for hub in made:
        hub.stop(3.0)
    leaked = [t for t in threading.enumerate() if t.name == "acm-hub" and t.is_alive()]
    assert leaked == [], "an acm-hub network thread was left running"


@pytest.fixture
def backoff(monkeypatch):
    """backoff_delay() replaced by a recorder (the real one never returns < 1 s): `fails` = the
    argument of every call, `delay` = what the thread then waits."""
    rec = types.SimpleNamespace(fails=[], delay=0.01)

    def fake(fails, rand=random.uniform):
        rec.fails.append(fails)
        return rec.delay

    monkeypatch.setattr(acm_hub, "backoff_delay", fake)
    return rec


def running(hubs, **kw):
    """A started hub whose network thread idles inside loop(); the test drives paho's callbacks
    itself from its own thread (`client.deliver_connack()`, `client.ack(mid)`)."""
    hub, client = hubs(**kw)
    hub.start()
    wait_for(lambda: "connect" in client.names(), what="connect()")
    return hub, client


def connected(hubs, **kw):
    hub, client = running(hubs, **kw)
    client.deliver_connack(0)
    client.published.clear()               # the retained `_state online` of on_connect
    return hub, client


def log_text(caplog):
    fmt = logging.Formatter()
    parts = []
    for r in caplog.records:
        parts += [r.getMessage(), repr(r.args), str(r.exc_text), str(r.msg)]
        if r.exc_info:
            parts.append(fmt.formatException(r.exc_info))
    return "\n".join(parts)


# ======================================================================
# A. pure helpers
# ======================================================================
@pytest.mark.parametrize("url,expected", [
    ("wss://hub.example.test/hub/mqtt", ("hub.example.test", 443, "/hub/mqtt")),
    ("wss://hub.example.test", ("hub.example.test", 443, "/")),
    ("wss://hub.example.test/", ("hub.example.test", 443, "/")),
    ("wss://hub.example.test/mqtt/", ("hub.example.test", 443, "/mqtt")),
    ("wss://hub.example.test:8443/a/b", ("hub.example.test", 8443, "/a/b")),
    ("WSS://Hub.Example.Test:9001/mqtt", ("hub.example.test", 9001, "/mqtt")),
    ("  wss://hub.example.test/mqtt  ", ("hub.example.test", 443, "/mqtt")),
], ids=["path-kept", "no-path", "root", "trailing-slash", "explicit-port", "case", "whitespace"])
def test_parse_hub_url_accepts_only_a_plain_wss_url(url, expected):
    assert parse_hub_url(url) == expected


@pytest.mark.parametrize("url", [
    "ws://hub.example.test/mqtt",                  # clear text: would send the key unencrypted
    "http://hub.example.test/mqtt",
    "https://hub.example.test/mqtt",
    "wss://user:pw@hub.example.test/mqtt",         # userinfo
    "wss://user@hub.example.test/mqtt",
    "wss://hub.example.test/mqtt?token=1",         # query
    "wss://hub.example.test/mqtt#frag",            # fragment
    "wss:///mqtt",                                 # no host
    "wss://",
    "wss://hub.example.test:abc/mqtt",             # bad port
    "wss://hub.example.test:0/mqtt",
    "wss://hub.example.test:99999/mqtt",
    "wss://hub.example.test:/mqtt",
    "wss://hub.example.test/mq tt",                # whitespace
    "wss://hub.example.test\\mqtt",                # backslash
    "", None, 123, b"wss://hub.example.test", "hub.example.test/mqtt",
], ids=lambda v: repr(v)[:40])
def test_parse_hub_url_refuses_everything_else(url):
    assert parse_hub_url(url) is None


@pytest.mark.parametrize("code", ["line_01", "A", "a.b-c_d", "0abc", "x" * 64, "EDGE-ABCD1234"])
def test_code_re_accepts_safe_codes(code):
    assert CODE_RE.match(code)


@pytest.mark.parametrize("code", [
    "", "a/b", "a+b", "a#", "#", "+", "a b", " a", "a ", "a\n", "a\nb", "_a", "-a", ".a", "x" * 65,
    "a\x00b", "é", "a/../b", "acm/other", "a b"])
def test_code_re_refuses_topic_injection_and_odd_codes(code):
    assert CODE_RE.match(code) is None


@pytest.mark.parametrize("code", [
    "", "a/b", "a+b", "a#", "a b", "a\n", "x" * 65, None, 5, b"line_01", "_x"])
def test_acm_hub_refuses_an_invalid_code_before_anything_is_built(code):
    built = []

    with pytest.raises(ValueError) as err:
        AcmHub(code, KEY, URL, client_factory=lambda **kw: built.append(kw))

    assert built == []
    assert KEY not in str(err.value)


@pytest.mark.parametrize("url", ["ws://hub.example.test/m", "http://h/x", "wss://u:p@h/x", "", None,
                                 "wss://h:abc/x"])
def test_acm_hub_refuses_a_bad_url_without_leaking_the_key(url):
    with pytest.raises(ValueError) as err:
        AcmHub(CODE, KEY, url, client_factory=lambda **kw: FakeClient())

    assert KEY not in str(err.value) and KEY not in repr(err.value)


@pytest.mark.parametrize("key", ["", None, 5, b"key"])
def test_acm_hub_refuses_a_missing_key(key):
    with pytest.raises(ValueError) as err:
        AcmHub(CODE, key, URL, client_factory=lambda **kw: FakeClient())

    assert "missing edge key" in str(err.value)


def test_backoff_delay_doubles_from_1_to_the_cap_and_stays_in_bounds():
    ones = lambda lo, hi: 1.0
    assert [backoff_delay(n, ones) for n in range(1, 9)] == [1, 2, 4, 8, 16, 32, 60, 60]
    assert backoff_delay(0, ones) == 1.0 and backoff_delay(-5, ones) == 1.0
    assert backoff_delay(10 ** 6, ones) == BACKOFF_CAP_S == 60.0
    for fails in list(range(-2, 40)) + [10 ** 9]:
        for rnd in (lambda lo, hi: lo, lambda lo, hi: hi, ones):
            assert 1.0 <= backoff_delay(fails, rnd) <= 60.0
    assert [round(backoff_delay(n, lambda lo, hi: hi), 1) for n in (1, 2, 3, 6, 7)] == [
        1.2, 2.4, 4.8, 38.4, 60.0]                              # jitter 1.2 is capped as well
    assert backoff_delay(2, lambda lo, hi: lo) == pytest.approx(1.6)     # jitter 0.8


def test_backoff_delay_asks_for_a_jitter_of_0_8_to_1_2_and_defaults_to_random():
    asked = []

    backoff_delay(3, lambda lo, hi: asked.append((lo, hi)) or 1.0)

    assert asked == [(0.8, 1.2)]
    samples = [backoff_delay(4) for _ in range(300)]
    assert all(8 * 0.8 <= s <= 8 * 1.2 for s in samples) and len(set(samples)) > 50


def test_topics_and_node_topic_are_built_from_the_code():
    assert topics("line_01") == {"state": "acm/line_01/_state", "rec": "acm/line_01/_rec",
                                 "claim": "acm/line_01/_claim", "down": "acm/line_01/_down"}
    assert node_topic("line_01", "N-1", "_birth") == "acm/line_01/N-1/_birth"


def test_claim_payload_is_the_fixed_json_and_only_the_sha256_of_the_secret():
    sha = "ab" * 32

    raw = claim_payload("N-1", sha, "0.9", "edge_collector", "10.0.0.5", "Name 1")

    assert json.loads(raw) == {"serial": "N-1", "secret_sha256": sha, "fw": "0.9",
                               "board": "edge_collector", "ip": "10.0.0.5", "rssi": 0,
                               "name": "Name 1"}
    assert b" " not in raw.replace(b"Name 1", b"")           # compact separators
    with pytest.raises(ValueError):
        claim_payload("N-1", sha, "0.9", "b", "ip", float("nan"))     # allow_nan=False


def test_birth_payload_carries_fw_board_ip_config_and_falls_back_over_16kb():
    raw = birth_payload("0.9", "edge_collector", "10.0.0.5", {"source": "node"})
    assert json.loads(raw) == {"fw": "0.9", "board": "edge_collector", "ip": "10.0.0.5",
                               "config": {"source": "node"}}

    big = birth_payload("0.9", "edge_collector", "10.0.0.5", {"junk": "x" * 20000})

    assert len(big) <= 16384
    assert json.loads(big) == {"fw": "0.9", "board": "edge_collector", "ip": "10.0.0.5", "config": {}}
    edge = birth_payload("0.9", "b", "ip", {"k": "y" * (16384 - 80)})
    assert len(edge) <= 16384


@pytest.mark.parametrize("serial,ok", [("N-1", True), ("a" * 64, True), ("a" * 65, False), ("", False),
                                       ("a/b", False), ("a b", False), (None, False), (5, False)])
def test_valid_node_serial(serial, ok):
    assert valid_node_serial(serial) is ok


# ======================================================================
# B. the hub with an injected fake client
# ======================================================================
def test_client_is_built_with_the_exact_identity_the_hub_demands(hubs):
    hub, client = hubs(max_inflight=50)

    hub.start()

    # the hub refuses every other client id with rc=5 (measured live): NO suffix, nothing extra
    # reconnect_on_failure=False: a CONNACK rc=1 must not trigger paho's silent MQTT 3.1 downgrade
    assert client.kwargs == {"client_id": "edge-line_01", "clean_session": True,
                             "transport": "websockets", "reconnect_on_failure": False}
    assert client.username == (CODE, KEY)
    assert client.ws_path == "/hub/mqtt"
    assert client.will == ("acm/line_01/_state", b"offline", 1, True)
    assert client.inflight == 50
    assert client.queue_cap == 150               # inflight + 100: FULL backpressure, not unbounded
    assert client.tls_calls == 0                 # fake injected: tls_set is the default factory's job


def test_ws_path_defaults_to_root_and_connect_gets_host_port_keepalive(hubs):
    hub, client = hubs(url="wss://hub.example.test:8443")

    hub.start()
    wait_for(lambda: client.connect_args, what="connect()")

    assert client.ws_path == "/"
    assert client.connect_args == [("hub.example.test", 8443, KEEPALIVE_S)]


def test_max_inflight_is_only_set_when_positive(hubs):
    hub, client = hubs()

    hub.start()

    assert client.inflight is None and client.queue_cap is None


def test_default_factory_uses_the_real_paho_client_with_default_ca_and_hostname_check():
    hub = AcmHub(CODE, KEY, URL)

    client = hub._make_client()

    assert isinstance(client, mqtt.Client)
    assert client._client_id == b"edge-line_01" and client._transport == "websockets"
    assert client._ssl is True and client._tls_insecure is False
    assert client._ssl_context.verify_mode == ssl.CERT_REQUIRED
    assert client._ssl_context.check_hostname is True


def test_start_twice_builds_one_client_and_one_thread(hubs):
    hub, client = hubs()

    hub.start()
    hub.start()
    wait_for(lambda: "connect" in client.names(), what="connect()")

    assert client.names().count("connect") == 1
    assert len([t for t in threading.enumerate() if t.name == "acm-hub"]) == 1


def test_on_connect_subscribes_down_qos1_and_publishes_retained_online_once(hubs):
    hub, client = running(hubs)
    assert hub.connected is False and hub.status()["state"] == STATUS_CONNECTING

    client.deliver_connack(0)

    assert client.subscribed == [("acm/line_01/_down", 1)]
    assert client.published == [("acm/line_01/_state", b"online", 1, True)]
    assert hub.connected is True
    status = hub.status()
    assert status["state"] == STATUS_CONNECTED and status["error"] == ""
    assert status["host"] == "hub.example.test" and status["connected_since"] > 0


def test_every_connect_subscribes_again_and_does_not_queue_a_second_online(hubs):
    hub, client = running(hubs)

    client.deliver_connack(0)
    client.on_disconnect(client, None, 1)
    client.deliver_connack(0)                  # clean_session: the subscription is gone, redo it

    assert client.subscribed == [("acm/line_01/_down", 1)] * 2
    assert client.published == [("acm/line_01/_state", b"online", 1, True)]   # 1st copy un-acked: DUP
    client.ack(1)
    client.on_disconnect(client, None, 1)
    client.deliver_connack(0)
    assert len(client.published) == 2


def test_a_refused_connack_neither_subscribes_nor_publishes_and_reports_refused(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = running(hubs)

    client.deliver_connack(5)

    assert client.subscribed == [] and client.published == []
    assert hub.connected is False
    assert hub.status()["state"] == STATUS_REFUSED
    assert hub.status()["error"] == "refused (rc=5)"
    assert KEY not in log_text(caplog)


def test_publish_is_offline_until_connected_and_never_calls_paho(hubs):
    hub, client = running(hubs)

    assert hub.publish("acm/line_01/N-1/_state", b"online", retain=True) == (OFFLINE, None)
    assert hub.publish("acm/line_01/_rec", b"x", kind="rec") == (OFFLINE, None)

    assert client.published == [] and "publish" not in client.names()


def test_publish_offline_again_after_a_disconnect(hubs):
    hub, client = connected(hubs)
    assert hub.publish("t", b"1")[0] == SENT

    client.on_disconnect(client, None, 1)

    assert hub.connected is False
    assert hub.publish("t", b"2") == (OFFLINE, None)
    assert [p[1] for p in client.published] == [b"1"]


def test_publish_is_qos1_with_retain_and_utf8_for_text(hubs):
    hub, client = connected(hubs)

    assert hub.publish("acm/line_01/N-1/_birth", "xin chào", retain=True)[0] == SENT
    assert hub.publish("acm/line_01/_claim", b"c")[0] == SENT

    assert client.published == [("acm/line_01/N-1/_birth", "xin chào".encode("utf-8"), 1, True),
                                ("acm/line_01/_claim", b"c", 1, False)]


def test_publish_dedupe_pushes_no_second_copy_of_the_same_topic_and_payload(hubs):
    hub, client = connected(hubs)

    first = hub.publish("acm/line_01/N-1/_state", b"online", retain=True, dedupe=True)
    second = hub.publish("acm/line_01/N-1/_state", b"online", retain=True, dedupe=True)

    assert first[0] == SENT and second == (DUP, first[1])
    assert len(client.published) == 1


def test_a_changed_payload_adds_exactly_one_more_copy_and_an_other_topic_is_independent(hubs):
    hub, client = connected(hubs)
    topic = "acm/line_01/N-1/_state"

    hub.publish(topic, b"online", retain=True, dedupe=True)
    changed = hub.publish(topic, b"offline", retain=True, dedupe=True)
    again = hub.publish(topic, b"offline", retain=True, dedupe=True)
    other = hub.publish("acm/line_01/N-2/_state", b"offline", retain=True, dedupe=True)

    assert changed[0] == SENT and again == (DUP, changed[1]) and other[0] == SENT
    assert [p[1] for p in client.published] == [b"online", b"offline", b"offline"]


def test_without_dedupe_the_same_payload_is_published_again(hubs):
    hub, client = connected(hubs)

    hub.publish("t", b"x")
    hub.publish("t", b"x")

    assert len(client.published) == 2


def test_an_acked_copy_can_be_published_again_even_if_it_is_identical(hubs):
    hub, client = connected(hubs)
    status, mid = hub.publish("t", b"x", dedupe=True)

    client.ack(mid)

    assert hub.publish("t", b"x", dedupe=True)[0] == SENT
    assert len(client.published) == 2


def test_an_ack_of_an_older_copy_does_not_free_the_newer_copys_dedupe(hubs):
    hub, client = connected(hubs)
    _, old = hub.publish("t", b"a", dedupe=True)
    _, new = hub.publish("t", b"b", dedupe=True)

    client.ack(old)

    assert hub.publish("t", b"b", dedupe=True) == (DUP, new)
    client.ack(new)
    assert hub.publish("t", b"b", dedupe=True)[0] == SENT


def test_rec_is_one_in_flight_and_freed_only_by_its_own_ack(hubs):
    hub, client = connected(hubs)

    status, rec_mid = hub.publish("acm/line_01/_rec", b"batch-1", kind="rec")
    assert status == SENT and hub.rec_in_flight is True
    again = hub.publish("acm/line_01/_rec", b"batch-2", kind="rec")
    assert again == (BUSY, rec_mid)

    _, state_mid = hub.publish("acm/line_01/N-1/_state", b"online", retain=True, dedupe=True)
    _, claim_mid = hub.publish("acm/line_01/_claim", b"c", dedupe=True)
    client.ack(state_mid)
    client.ack(claim_mid)
    client.ack(999)                                           # a stranger
    assert hub.rec_in_flight is True
    assert hub.publish("acm/line_01/_rec", b"batch-2", kind="rec") == (BUSY, rec_mid)

    client.ack(rec_mid)
    assert hub.rec_in_flight is False
    assert hub.publish("acm/line_01/_rec", b"batch-2", kind="rec")[0] == SENT
    assert [p[1] for p in client.published if p[0].endswith("/_rec")] == [b"batch-1", b"batch-2"]


def test_a_busy_rec_is_checked_before_paho_is_touched_and_never_deduped(hubs):
    hub, client = connected(hubs)
    hub.publish("acm/line_01/_rec", b"same", kind="rec")
    calls = len(client.published)

    assert hub.publish("acm/line_01/_rec", b"same", kind="rec", dedupe=True)[0] == BUSY

    assert len(client.published) == calls


def test_rec_is_not_added_to_the_dedupe_table(hubs):
    hub, client = connected(hubs)
    _, rec_mid = hub.publish("acm/line_01/_rec", b"x", kind="rec")
    client.ack(rec_mid)

    assert hub.publish("acm/line_01/_rec", b"x", kind="rec", dedupe=True)[0] == SENT


def test_early_ack_before_the_mid_is_recorded_leaves_nothing_that_blocks_later_publishes(hubs):
    hub, client = connected(hubs)
    client.on_publish_hook = lambda c, mid: c.ack(mid)      # PUBACK beats publish() returning

    first = hub.publish("t", b"x", dedupe=True)
    second = hub.publish("t", b"x", dedupe=True)

    assert first[0] == SENT and second[0] == SENT            # not DUP: the first is already acked
    assert len(client.published) == 2


def test_early_ack_of_a_rec_does_not_leave_a_rec_in_flight(hubs):
    hub, client = connected(hubs)
    client.on_publish_hook = lambda c, mid: c.ack(mid)

    first = hub.publish("acm/line_01/_rec", b"batch", kind="rec")

    assert first[0] == SENT
    assert hub.rec_in_flight is False
    assert hub.publish("acm/line_01/_rec", b"batch", kind="rec")[0] == SENT


def test_publish_holds_no_private_lock_while_it_calls_paho(hubs):
    """paho calls on_publish while holding its own _out_message_mutex, so a lock held around
    client.publish() would deadlock (AB-BA). The ack comes from ANOTHER thread here, exactly like
    the network thread; it must complete while publish() is still inside paho."""
    hub, client = connected(hubs)
    finished = []

    def other_thread_acks(c, mid):
        worker = threading.Thread(target=c.ack, args=(mid,), daemon=True)
        worker.start()
        worker.join(1.0)
        finished.append(not worker.is_alive())
        worker.join(5.0)

    client.on_publish_hook = other_thread_acks

    result = hub.publish("t", b"x", dedupe=True)

    assert finished == [True], "on_publish blocked while publish() was inside paho"
    assert result[0] == SENT
    assert hub.publish("t", b"x", dedupe=True)[0] == SENT          # and the early ack was consumed


def test_the_early_ack_set_is_bounded(hubs):
    hub, client = connected(hubs)

    for mid in range(1000, 1000 + 5000):
        client.ack(mid)                       # acks of messages the hub never tracked

    assert len(hub._early_acks) <= acm_hub._EARLY_ACKS_MAX      # no unbounded growth
    assert hub.publish("t", b"x", dedupe=True)[0] == SENT


def test_queue_full_is_reported_and_records_no_mid(hubs):
    hub, client = connected(hubs)
    client.publish_rc.append(mqtt.MQTT_ERR_QUEUE_SIZE)

    assert hub.publish("acm/line_01/_rec", b"batch", kind="rec") == (FULL, None)

    assert hub.rec_in_flight is False
    assert hub.publish("acm/line_01/_rec", b"batch", kind="rec")[0] == SENT
    client.publish_rc.append(mqtt.MQTT_ERR_QUEUE_SIZE)
    assert hub.publish("t", b"x", dedupe=True) == (FULL, None)
    assert hub.publish("t", b"x", dedupe=True)[0] == SENT           # FULL left no copy behind


def test_a_paho_exception_is_an_error_status_and_logs_no_secret(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = connected(hubs)
    client.publish_exc = ValueError("Invalid topic.")

    assert hub.publish("bad topic", b"x", dedupe=True) == (ERROR, None)

    client.publish_exc = None
    assert hub.publish("bad topic", b"x", dedupe=True)[0] == SENT
    assert KEY not in log_text(caplog)
    assert any("ValueError" in r.getMessage() for r in caplog.records)


def test_a_subscribe_failure_is_logged_and_the_retained_online_is_still_published(hubs, caplog):
    caplog.set_level(logging.DEBUG)
    hub, client = running(hubs)
    client.subscribe_exc = RuntimeError("not today")

    client.deliver_connack(0)

    assert hub.connected is True
    assert client.published == [("acm/line_01/_state", b"online", 1, True)]
    assert any(r.levelno == logging.WARNING and "subscribe" in r.getMessage() for r in caplog.records)


def test_down_messages_are_forwarded_only_for_the_down_topic_and_under_the_limit(hubs):
    got = []
    hub, client = hubs(on_down=got.append)
    hub.start()

    def msg(topic, payload):
        return types.SimpleNamespace(topic=topic, payload=payload)

    client.on_message(client, None, msg("acm/line_01/_down", b'{"a":1}'))
    client.on_message(client, None, msg("acm/line_01/_rec", b"x"))
    client.on_message(client, None, msg("acm/other/_down", b"x"))
    client.on_message(client, None, msg("acm/line_01/_down", b"x" * (DOWN_MAX_BYTES + 1)))
    client.on_message(client, None, msg("acm/line_01/_down", b"y" * DOWN_MAX_BYTES))

    assert got == [b'{"a":1}', b"y" * DOWN_MAX_BYTES]


def test_status_has_no_secret_and_only_the_host_of_the_url(hubs):
    hub, client = connected(hubs)
    client.deliver_connack(5)

    blob = json.dumps(hub.status())

    assert KEY not in blob and "/hub/mqtt" not in blob and "wss://" not in blob
    assert set(hub.status()) == {"state", "error", "reconnects", "connected_since", "host"}
    assert KEY not in repr(hub) and KEY not in str(hub.status())


def test_no_log_record_contains_the_key_over_a_whole_life(hubs, caplog, backoff):
    caplog.set_level(logging.DEBUG)
    client = FakeClient()
    client.connect_script.append(OSError("[Errno 111] Connection refused"))
    client.reconnect_script.extend([ssl.SSLError("handshake"), ValueError("ws 403")])
    client.loop_script.extend([connack(5), lost()])
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: client.names().count("reconnect") >= 3, what="three attempts")
    client.publish_exc = ValueError("bad")
    client.subscribe_exc = RuntimeError("no")
    client.deliver_connack(0)
    hub.publish("t", b"x")
    hub.stop(3.0)

    text = log_text(caplog)
    assert KEY not in text
    assert len(caplog.records) >= 4


def test_callbacks_run_on_the_asyncio_loop_thread_not_on_the_network_thread(hubs):
    async def scenario():
        loop = asyncio.get_running_loop()
        loop_thread = threading.get_ident()
        seen = {}
        client = FakeClient()
        client.loop_script.extend([connack(0)])
        hub, _ = hubs(
            client=client, loop=loop,
            on_connected=lambda: seen.setdefault("connected", threading.get_ident()),
            on_disconnected=lambda: seen.setdefault("disconnected", threading.get_ident()),
            on_ack=lambda mid: seen.setdefault("ack", (threading.get_ident(), mid)),
            on_down=lambda payload: seen.setdefault("down", (threading.get_ident(), payload)))
        hub.start()
        for _ in range(400):
            if "connected" in seen:
                break
            await asyncio.sleep(0.005)
        net_thread = next(iter(client.threads_of("loop")))
        client.ack(7)
        client.on_message(client, None, types.SimpleNamespace(topic="acm/line_01/_down",
                                                              payload=b"d"))
        client.on_disconnect(client, None, 1)
        for _ in range(400):
            if {"ack", "down", "disconnected"} <= set(seen):
                break
            await asyncio.sleep(0.005)
        return loop_thread, net_thread, seen

    loop_thread, net_thread, seen = asyncio.run(scenario())

    assert net_thread != loop_thread
    assert seen["connected"] == loop_thread
    assert seen["ack"] == (loop_thread, 7)
    assert seen["down"] == (loop_thread, b"d")
    assert seen["disconnected"] == loop_thread


def test_a_closed_asyncio_loop_never_makes_a_callback_raise(hubs):
    loop = asyncio.new_event_loop()
    loop.close()
    seen = []
    hub, client = running(hubs, loop=loop, on_connected=lambda: seen.append("c"),
                          on_disconnected=lambda: seen.append("d"),
                          on_ack=lambda mid: seen.append(mid), on_down=lambda p: seen.append(p))

    client.deliver_connack(0)
    client.ack(3)
    client.on_message(client, None, types.SimpleNamespace(topic="acm/line_01/_down", payload=b"x"))
    client.on_disconnect(client, None, 1)

    assert hub.connected is False and seen == []


def test_without_a_loop_callbacks_run_directly_and_a_missing_callback_is_ignored(hubs):
    seen = []
    hub, client = running(hubs, on_connected=lambda: seen.append("connected"))

    client.deliver_connack(0)
    client.ack(1)
    client.on_message(client, None, types.SimpleNamespace(topic="acm/line_01/_down", payload=b"x"))

    assert seen == ["connected"]


# ======================================================================
# C. the REAL paho client, never connected: what paho keeps and resends
# ======================================================================
def real_hub(queue_size=0, max_inflight=0):
    hub = AcmHub(CODE, KEY, URL, None, max_inflight=max_inflight, client_factory=mqtt.Client)
    client = hub._make_client()
    hub._client = client
    if queue_size:
        client.max_queued_messages_set(queue_size)
    return hub, client


def queued(client):
    return [(m.topic, m.payload, m.state, m.dup, m.mid) for m in client._out_messages.values()]


def test_real_paho_client_carries_the_identity_will_path_and_inflight():
    hub, client = real_hub(max_inflight=30)

    assert client._client_id == b"edge-line_01"
    assert client._username == b"line_01" and client._password == KEY.encode()
    assert client._clean_session is True and client._transport == "websockets"
    assert client._websocket_path == "/hub/mqtt"
    assert (client._will_topic, client._will_payload, client._will_qos, client._will_retain) == (
        b"acm/line_01/_state", b"offline", 1, True)
    assert client._max_inflight_messages == 30


def test_real_paho_publish_is_never_called_while_the_hub_is_disconnected():
    hub, client = real_hub()

    assert hub.publish("acm/line_01/_claim", b"c") == (OFFLINE, None)
    assert hub.publish("acm/line_01/_rec", b"r", kind="rec") == (OFFLINE, None)

    assert queued(client) == []


def test_real_paho_a_publish_as_the_link_drops_is_queued_with_no_conn_and_its_mid_is_recorded():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)        # hub thinks it is connected; paho has no socket
    wait_state = hub.status()["state"]
    assert wait_state == STATUS_CONNECTED
    state_mid = queued(client)[0][4]
    client.on_connect(client, None, {}, 0)        # a reconnect is just a second CONNACK for paho

    status, mid = hub.publish("acm/line_01/_claim", b"claim", dedupe=True)

    assert status == SENT and mid is not None
    held = [m for m in client._out_messages.values() if m.mid == mid][0]
    assert held.state == mqtt.mqtt_ms_publish                # paho: NO_CONN, will send it later
    assert held.dup is False
    assert hub.publish("acm/line_01/_claim", b"claim", dedupe=True) == (DUP, mid)
    assert [t for t, *_ in queued(client)].count("acm/line_01/_claim") == 1
    assert state_mid in client._out_messages


def test_real_paho_reconnect_reset_keeps_the_same_mid_and_sets_dup_only_for_sent_messages():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    _, never_sent = hub.publish("acm/line_01/_claim", b"c", dedupe=True)
    _, was_sent = hub.publish("acm/line_01/N-1/_birth", b"b", retain=True, dedupe=True)
    client._out_messages[was_sent].state = mqtt.mqtt_ms_wait_for_puback      # it did go out

    client._messages_reconnect_reset()                         # what reconnect() does first

    by_mid = {m.mid: m for m in client._out_messages.values()}
    assert set(by_mid) >= {never_sent, was_sent}               # nobody got a new mid
    assert by_mid[never_sent].dup is False
    assert by_mid[was_sent].dup is True
    assert by_mid[never_sent].state == by_mid[was_sent].state == mqtt.mqtt_ms_publish
    assert hub.publish("acm/line_01/_claim", b"c", dedupe=True) == (DUP, never_sent)
    assert hub.publish("acm/line_01/N-1/_birth", b"b", retain=True, dedupe=True) == (DUP, was_sent)


def test_real_paho_a_failed_reconnect_attempt_keeps_the_queue_and_connect_sets_the_host_first():
    """Premise (c): a connect() that fails at the socket leaves the host set, so the thread may
    call reconnect() again and again; each call re-runs the reset and keeps every message."""
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    hub.publish("acm/line_01/_claim", b"c", dedupe=True)
    before = sorted(m.mid for m in client._out_messages.values())
    client._host, client._port = "", 0
    refused = []

    def refuse(*args, **kwargs):
        refused.append(1)
        raise OSError("no route")

    client._create_socket_connection = refuse
    with pytest.raises(OSError):
        client.connect("hub.example.test", 443, KEEPALIVE_S)
    assert client._host == "hub.example.test" and client._port == 443
    for _ in range(3):
        with pytest.raises(OSError):
            client.reconnect()

    assert len(refused) == 4
    assert sorted(m.mid for m in client._out_messages.values()) == before
    assert hub.publish("acm/line_01/_claim", b"c", dedupe=True)[0] == DUP


def test_real_paho_queue_size_records_no_mid_and_leaves_no_copy_or_rec():
    hub, client = real_hub(queue_size=1)
    client.on_connect(client, None, {}, 0)         # the retained `online` already fills the queue

    rec = hub.publish("acm/line_01/_rec", b"batch", kind="rec")
    claim = hub.publish("acm/line_01/_claim", b"c", dedupe=True)

    assert rec == (FULL, None) and claim == (FULL, None)
    assert hub.rec_in_flight is False
    assert len(client._out_messages) == 1
    online_mid = queued(client)[0][4]
    with client._out_message_mutex:
        client._do_on_publish(online_mid)           # paho's own ack path frees the slot
    assert hub.publish("acm/line_01/_claim", b"c", dedupe=True)[0] == SENT      # not DUP
    with client._out_message_mutex:
        client._do_on_publish(queued(client)[0][4])
    assert hub.publish("acm/line_01/_rec", b"batch", kind="rec")[0] == SENT


def test_real_paho_flaps_leave_one_rec_and_one_copy_per_retained_or_claim_topic():
    hub, client = real_hub()
    state_t, claim_t = "acm/line_01/_state", "acm/line_01/_claim"
    node_state_t, birth_t = "acm/line_01/N-1/_state", "acm/line_01/N-1/_birth"

    for _ in range(8):
        client.on_connect(client, None, {}, 0)            # republishes `_state online` (deduped)
        hub.publish(node_state_t, b"online", retain=True, dedupe=True)
        hub.publish(birth_t, b'{"fw":"1"}', retain=True, dedupe=True)
        hub.publish(claim_t, b"claim", dedupe=True)
        hub.publish("acm/line_01/_rec", b"batch", kind="rec")
        client.on_disconnect(client, None, 1)
        assert hub.publish(claim_t, b"claim", dedupe=True) == (OFFLINE, None)
        client._messages_reconnect_reset()

    count = Counter(m.topic for m in client._out_messages.values())
    assert count == {state_t: 1, node_state_t: 1, birth_t: 1, claim_t: 1, "acm/line_01/_rec": 1}


def test_real_paho_a_changed_payload_adds_one_copy_per_distinct_payload_only():
    hub, client = real_hub()
    claim_t = "acm/line_01/_claim"

    for payload in (b"v1", b"v1", b"v2", b"v2", b"v2"):
        client.on_connect(client, None, {}, 0)
        hub.publish(claim_t, payload, dedupe=True)
        client.on_disconnect(client, None, 1)
        client._messages_reconnect_reset()

    assert sorted(m.payload for m in client._out_messages.values()
                  if m.topic == claim_t) == [b"v1", b"v2"]


def test_real_paho_acks_through_paho_free_the_dedupe_and_rec_slots():
    hub, client = real_hub()
    client.on_connect(client, None, {}, 0)
    _, rec_mid = hub.publish("acm/line_01/_rec", b"batch", kind="rec")
    assert hub.rec_in_flight is True

    with client._out_message_mutex:
        client._do_on_publish(rec_mid)

    assert hub.rec_in_flight is False and rec_mid not in client._out_messages


# ======================================================================
# D. the own network thread, scripted
# ======================================================================
@pytest.mark.parametrize("first,second", [
    (OSError("[Errno 111] Connection refused"), ssl.SSLError("handshake failed")),
    (ssl.SSLError("certificate verify failed"), ValueError("websocket 403")),
    (ValueError("WebsocketConnectionError: bad status"), OSError("timed out")),
], ids=["os-then-ssl", "ssl-then-value", "value-then-os"])
def test_failures_of_connect_and_reconnect_are_retried_on_the_same_thread(hubs, backoff, first,
                                                                          second):
    client = FakeClient()
    client.connect_script.append(first)               # the very first attempt is connect()
    client.reconnect_script.extend([second, None])    # every later one is reconnect()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: hub.connected, what="connected after two failures")

    assert client.names() == ["connect", "reconnect", "reconnect"]
    assert backoff.fails == [1, 2]
    assert len(client.threads_of("connect", "reconnect", "loop")) == 1
    assert threading.get_ident() not in client.threads_of("connect")
    assert hub.status()["state"] == STATUS_CONNECTED and hub.status()["reconnects"] == 2


def test_the_hub_never_uses_pahos_own_thread_and_never_disconnects_from_another_thread(hubs, backoff):
    client = FakeClient()
    client.loop_script.extend([connack(0), lost(), connack(0)])
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: client.names().count("reconnect") >= 1 and hub.connected, what="reconnected")
    hub.request_reconnect()

    hub.stop(3.0)

    names = client.names()
    assert "loop_start" not in names and "loop_forever" not in names and "loop_stop" not in names
    network = client.threads_of("connect", "reconnect", "loop")
    assert len(network) == 1
    assert client.threads_of("disconnect") <= network          # disconnect() only on that thread
    assert names.count("connect") == 1                         # connect() once, then reconnect()


def test_consecutive_failures_grow_the_failure_counter_one_by_one(hubs, backoff):
    client = FakeClient()
    client.connect_script.append(OSError("down"))
    client.reconnect_script.extend([OSError("down")] * 3)
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: hub.connected, what="connected")

    assert backoff.fails == [1, 2, 3, 4]


def test_a_connack_refusal_is_reported_as_refused_with_a_backoff(hubs, backoff):
    backoff.delay = 30.0                          # hold the thread inside the wait: status stays
    client = FakeClient()
    client.loop_script.append(connack(5))         # CONNACK rc=5 + loop() -> MQTT_ERR_CONN_REFUSED
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: backoff.fails, what="a backoff after the refusal")

    status = hub.status()
    assert status["state"] == STATUS_REFUSED and status["error"] == "refused (rc=5)"
    assert status["reconnects"] == 1 and hub.connected is False
    assert backoff.fails == [1]
    assert KEY not in json.dumps(status)


def test_a_successful_connect_clears_the_previous_error(hubs, backoff):
    client = FakeClient()
    client.connect_script.append(OSError("[Errno 111] Connection refused"))
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: hub.connected, what="connected")

    assert hub.status()["error"] == "" and hub.status()["state"] == STATUS_CONNECTED
    assert hub.status()["reconnects"] == 1                  # the history of failures stays


def test_a_lost_connection_reports_error_and_reconnects(hubs, backoff):
    backoff.delay = 30.0
    client = FakeClient()
    client.loop_script.extend([connack(0), lost(mqtt.MQTT_ERR_CONN_LOST)])
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: backoff.fails, what="a backoff after the loss")

    assert hub.status()["state"] == STATUS_ERROR
    assert hub.status()["error"] == "connection lost (rc=%s)" % mqtt.MQTT_ERR_CONN_LOST
    assert hub.connected is False


def test_an_exception_out_of_loop_is_a_lost_connection_not_a_dead_thread(hubs, backoff):
    client = FakeClient()

    def boom(c):
        raise OSError("[Errno 104] Connection reset by peer")

    client.loop_script.extend([connack(0), boom, connack(0)])
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: client.names().count("reconnect") >= 1 and hub.connected, what="recovered")

    assert backoff.fails == [1]
    assert client.names() == ["connect", "reconnect"]


def test_a_connection_that_lived_long_enough_resets_the_failure_counter(hubs, backoff, monkeypatch):
    monkeypatch.setattr(acm_hub, "STABLE_S", 0.05)
    client = FakeClient()

    def long_lived_then_lost(c):
        time.sleep(0.2)
        return mqtt.MQTT_ERR_CONN_LOST

    client.loop_script.extend([connack(0), long_lived_then_lost,           # stable: counter -> 0
                               connack(0), lost(),                         # short: 1
                               connack(0), lost(),                         # short: 2
                               connack(0)])
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: len(backoff.fails) >= 3 and hub.connected, what="three drops")

    assert backoff.fails[:3] == [0, 1, 2]


def test_a_short_connection_does_not_reset_the_failure_counter(hubs, backoff):
    client = FakeClient()
    client.loop_script.extend([connack(0), lost(), connack(0), lost(), connack(0), lost(),
                               connack(0)])
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: len(backoff.fails) >= 3 and hub.connected, what="three drops")

    assert backoff.fails[:3] == [1, 2, 3]


def test_request_reconnect_makes_the_same_thread_call_reconnect(hubs, backoff):
    client = FakeClient()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="connected")
    assert client.names() == ["connect"]

    hub.request_reconnect()
    wait_for(lambda: "reconnect" in client.names(), what="reconnect()")

    assert client.names() == ["connect", "reconnect"]
    assert len(client.threads_of("connect", "reconnect", "loop")) == 1
    assert [t for t in threading.enumerate() if t.name == "acm-hub"].__len__() == 1
    assert "disconnect" not in client.names()                  # no foreign-thread disconnect
    assert backoff.fails == [1]


def test_a_reconnect_request_made_during_a_backoff_wait_is_dropped_not_repeated(hubs, backoff):
    backoff.delay = 0.3
    client = FakeClient()
    client.connect_script.append(OSError("down"))
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)

    hub.start()
    wait_for(lambda: backoff.fails, what="first failure")
    hub.request_reconnect()
    wait_for(lambda: hub.connected, what="connected")
    time.sleep(0.1)

    assert client.names() == ["connect", "reconnect"]         # one retry, not a second forced one


def test_stop_ends_the_thread_promptly_even_while_it_waits_in_backoff(hubs, backoff):
    backoff.delay = 60.0
    client = FakeClient()
    client.connect_script.append(OSError("down"))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: backoff.fails, what="the backoff wait to begin")
    thread = next(t for t in threading.enumerate() if t.name == "acm-hub")

    began = time.monotonic()
    hub.stop(5.0)

    assert time.monotonic() - began < 2.0
    assert not thread.is_alive()
    assert hub.status()["state"] == "stopped" and hub.connected is False


def test_stop_ends_the_thread_promptly_while_it_serves_a_quiet_connection(hubs):
    client = FakeClient()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="connected")
    thread = next(t for t in threading.enumerate() if t.name == "acm-hub")

    began = time.monotonic()
    hub.stop(5.0)

    assert time.monotonic() - began < 2.0 and not thread.is_alive()
    assert client.names()[-1] == "disconnect"


def test_stop_without_start_is_harmless(hubs):
    hub, client = hubs()

    hub.stop(1.0)

    assert hub.status()["state"] == "stopped" and client.calls == []


def test_graceful_stop_publishes_retained_offline_before_it_disconnects(hubs):
    client = FakeClient()
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="connected")
    client.published.clear()
    client.calls.clear()

    hub.stop(5.0)

    # a clean disconnect() DROPS the will, so without this publish the hub keeps `online` forever
    assert client.published == [("acm/line_01/_state", b"offline", 1, True)]
    names = client.all_names()
    assert names.index("publish") < names.index("disconnect")


def test_graceful_stop_waits_for_the_puback_of_offline_but_not_longer_than_the_flush_window(
        hubs, monkeypatch):
    monkeypatch.setattr(acm_hub, "SHUTDOWN_FLUSH_S", 0.4)
    client = FakeClient()
    client.auto_published = False                 # PUBACK never comes
    client.loop_script.append(connack(0))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: hub.connected, what="connected")

    began = time.monotonic()
    hub.stop(5.0)

    assert 0.3 <= time.monotonic() - began < 3.0
    assert client.names()[-1] == "disconnect"


def test_stop_while_not_connected_publishes_nothing_but_still_disconnects(hubs, backoff):
    backoff.delay = 60.0
    client = FakeClient()
    client.connect_script.append(OSError("down"))
    hub, _ = hubs(client=client)
    hub.start()
    wait_for(lambda: backoff.fails, what="a failed attempt")

    hub.stop(5.0)

    assert client.published == []
    assert client.names()[-1] == "disconnect"
