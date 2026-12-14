# -*- coding: utf-8 -*-
"""Test edge_collector/acm_identity.py (plan acm-edge-upgrade, bước 7a): khóa edge, mã kiểm
tra, lưu bền, sanitizer, thông tin máy.

Mã kiểm tra được ghim bằng vector tính ĐỘC LẬP: chạy chính `compute_check_code` của Odoo
(pcm_core/models/pcm_edge_enroll.py) từ mã nguồn và công thức Go của acm-edge
(internal/identity/identity.go CheckCode) - hai bên cho cùng kết quả. Test KHÔNG gọi
`compute_check_code` của edge để tạo giá trị mong đợi.

Không đụng mạng thật: `_lan_ip` được thử bằng class socket giả; conftest._no_real_network
làm test ĐỎ nếu lỡ chạm socket thật."""
import hashlib
import json
import logging
import re
import socket
import sqlite3
import types

import pytest

import edge_collector.acm_identity as acm_identity
from edge_collector.acm_identity import (
    AcmIdentity, CONTACT_MAX, EDGE_VERSION, HOSTNAME_MAX, KV_KEY, MACHINE_ID_MAX, NAME_MAX,
    code_hint, compute_check_code, load_or_create_identity, machine_info, sanitize_contact,
    sanitize_name)
from edge_collector.store import Store

# key -> mã kiểm tra, tính độc lập bằng Odoo compute_check_code + công thức Go.
CHECK_VECTORS = [
    ("0" * 62 + "ff", "904-157"),
    ("1" * 64, "279-470"),
    ("1e" + "5" * 62, "694-412"),
    ("a" * 64, "638-286"),
    ("0123456789abcdef" * 4, "679-682"),
]
# Khóa mà `Store.kv_set(KV, key)` trần sẽ đọc lại thành SỐ (json.loads): "1"*64 -> int,
# "1e555..." -> float inf.
JSON_NUMBER_LIKE_KEYS = ["1" * 64, "1e" + "5" * 62]


def _odoo_clean(value, limit):
    """Bản sao enroll.py `_clean` (đọc từ Odoo, không import): None = Odoo TỪ CHỐI cả request."""
    if value is None:
        return ""
    if not isinstance(value, str):
        return None
    value = value.strip()
    if len(value) > limit or any(not c.isprintable() for c in value):
        return None
    return value


def _fixed_key(monkeypatch, key):
    """Ép secrets.token_hex trả `key` (ghi lại đối số) -> kiểm được dùng `secrets` + 32 byte."""
    calls = []

    def fake(nbytes=None):
        calls.append(nbytes)
        return key

    monkeypatch.setattr(acm_identity.secrets, "token_hex", fake)
    return calls


# ----------------------------------------------------------------------
# 1. Mã kiểm tra
# ----------------------------------------------------------------------
@pytest.mark.parametrize("key,expected", CHECK_VECTORS)
def test_check_code_matches_pinned_odoo_and_go_vectors(key, expected):
    assert compute_check_code(key) == expected
    assert AcmIdentity(key).check_code == expected


def test_check_code_independent_formula_agrees_with_vectors():
    """Đối chiếu chéo: công thức tính lại ngay trong test == vector ghim (chống ghim nhầm)."""
    for key, expected in CHECK_VECTORS:
        n = int.from_bytes(hashlib.sha256(b"acm-edge-check:" + key.encode()).digest()[:4],
                           "big") % 10 ** 6
        assert "%03d-%03d" % (n // 1000, n % 1000) == expected


def test_check_code_format_deterministic_and_sensitive_to_every_key_change():
    key = "0123456789abcdef" * 4
    code = compute_check_code(key)
    assert re.fullmatch(r"\d{3}-\d{3}", code)
    assert compute_check_code(key) == code
    flipped = ("f" if key[-1] != "f" else "e")
    assert compute_check_code(key[:-1] + flipped) != code
    assert compute_check_code(("f" if key[0] != "f" else "e") + key[1:]) != code


def test_check_code_zero_padded_halves():
    """Mọi khóa đều cho đúng 3+3 chữ số có đệm 0 (giá trị nhỏ không được rụng số 0)."""
    for i in range(200):
        key = "%064x" % (i * 7919)
        assert re.fullmatch(r"\d{3}-\d{3}", compute_check_code(key))


# ----------------------------------------------------------------------
# 2. Khóa edge + lưu bền
# ----------------------------------------------------------------------
def test_generated_key_is_64_lowercase_hex_and_distinct_per_store(tmp_path):
    keys = {load_or_create_identity(Store(tmp_path / ("k%d.db" % i))).key for i in range(8)}
    assert len(keys) == 8
    for key in keys:
        assert re.fullmatch(r"[0-9a-f]{64}", key)


def test_key_comes_from_secrets_with_256_bits(tmp_path, monkeypatch):
    calls = _fixed_key(monkeypatch, "ab" * 32)

    identity = load_or_create_identity(Store(tmp_path / "s.db"))

    assert identity.key == "ab" * 32
    assert calls == [32]


def test_identity_round_trips_a_reopened_store(tmp_path):
    db = tmp_path / "x.db"
    first = load_or_create_identity(Store(db))

    again = load_or_create_identity(Store(db))     # file đã có -> khóa cũ, KHÔNG sinh mới

    assert again.key == first.key
    assert again.check_code == first.check_code


@pytest.mark.parametrize("key", JSON_NUMBER_LIKE_KEYS)
def test_number_like_key_is_stored_json_quoted_and_returns_identical_string(
        tmp_path, monkeypatch, key):
    """kv_get luôn json.loads: lưu trần thì "1"*64 -> int, "1e555.." -> float inf. json.dumps
    bọc lại là thứ giữ khóa thành CHUỖI (mutant lưu thẳng chuỗi phải đỏ)."""
    db = tmp_path / "num.db"
    calls = _fixed_key(monkeypatch, key)

    created = load_or_create_identity(Store(db))
    assert created.key == key

    raw = sqlite3.connect(str(db)).execute(
        "SELECT value FROM kv WHERE key=?", (KV_KEY,)).fetchone()[0]
    assert raw == json.dumps(key)                   # có dấu ngoặc kép trong cột
    reloaded = load_or_create_identity(Store(db))
    assert isinstance(reloaded.key, str)
    assert reloaded.key == key
    assert calls == [32]                            # lần nạp lại KHÔNG sinh khóa mới


@pytest.mark.parametrize("key", JSON_NUMBER_LIKE_KEYS)
def test_raw_unquoted_number_like_value_is_not_a_valid_stored_key(tmp_path, key):
    """Nếu ai đó (hoặc bản cũ) lưu trần, đọc lại ra số -> bị coi là hỏng, sinh khóa mới,
    chứ không bao giờ trả về một khóa là số."""
    st = Store(tmp_path / "raw.db")
    st.kv_set(KV_KEY, key)
    assert not isinstance(st.kv_get(KV_KEY), str)        # tiền đề: đúng là bị đọc thành số

    identity = load_or_create_identity(st)

    assert isinstance(identity.key, str) and identity.key != key
    assert st.kv_get(KV_KEY) == identity.key


_STORED_JUNK = [
    123,                      # không phải chuỗi
    12.5,
    ["a" * 64],
    {"k": "a" * 64},
    "short",
    "A" * 64,                 # hex HOA
    "g" * 64,                 # không phải hex
    "a" * 63,
    "a" * 65,
    "",
]


@pytest.mark.parametrize("junk", _STORED_JUNK, ids=repr)
def test_corrupt_stored_value_generates_new_key_and_warns_without_echoing_it(
        tmp_path, caplog, junk):
    st = Store(tmp_path / "bad.db")
    st.kv_set(KV_KEY, junk)

    with caplog.at_level(logging.DEBUG, logger="edge.acm_identity"):
        identity = load_or_create_identity(st)

    assert re.fullmatch(r"[0-9a-f]{64}", identity.key)
    assert st.kv_get(KV_KEY) == identity.key
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    # Giá trị cũ (có thể là một khóa bị hỏng) và khóa mới không được lọt vào log.
    blob = " ".join(r.getMessage() + str(r.args) + str(r.exc_text) for r in caplog.records)
    assert identity.key not in blob
    if isinstance(junk, str) and len(junk) >= 10:
        assert junk not in blob


def test_corrupt_stored_marker_text_never_reaches_the_log(tmp_path, caplog):
    marker = "SECRET-LOOKING-STORED-VALUE-12345"
    st = Store(tmp_path / "m.db")
    st.kv_set(KV_KEY, json.dumps(marker))

    with caplog.at_level(logging.DEBUG, logger="edge.acm_identity"):
        load_or_create_identity(st)

    assert caplog.records
    assert all(marker not in r.getMessage() and marker not in str(r.args)
               for r in caplog.records)


def test_valid_stored_key_is_reused_silently(tmp_path, caplog):
    st = Store(tmp_path / "ok.db")
    st.kv_set(KV_KEY, json.dumps("c" * 64))

    with caplog.at_level(logging.DEBUG, logger="edge.acm_identity"):
        identity = load_or_create_identity(st)

    assert identity.key == "c" * 64
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


class _FakeStore:
    """kv giả để bẻ từng nhánh lỗi của load_or_create_identity."""

    def __init__(self, get_value=None, set_error=None, lie_on_readback=False):
        self.get_value = get_value
        self.set_error = set_error
        self.lie_on_readback = lie_on_readback
        self.written = None

    def kv_get(self, key, default=None):
        if self.written is not None and not self.lie_on_readback:
            return json.loads(self.written)
        return self.get_value

    def kv_set(self, key, value):
        if self.set_error is not None:
            raise self.set_error
        self.written = value


def test_kv_set_failure_propagates_and_no_key_is_returned():
    store = _FakeStore(set_error=OSError("disk full"))

    with pytest.raises(OSError, match="disk full"):
        load_or_create_identity(store)


def test_read_back_mismatch_raises_runtime_error():
    store = _FakeStore(lie_on_readback=True)       # ghi được nhưng đọc lại ra khác (None)

    with pytest.raises(RuntimeError):
        load_or_create_identity(store)
    assert store.written is not None               # đã thử ghi - lỗi nằm ở bước đọc lại


def test_read_back_returning_another_valid_key_is_also_an_error():
    other = "e" * 64

    class Other(_FakeStore):
        def kv_get(self, key, default=None):
            return self.get_value if self.written is None else other

    store = Other()
    with pytest.raises(RuntimeError):
        load_or_create_identity(store)


# ----------------------------------------------------------------------
# AcmIdentity: kiểm khóa + repr không lộ khóa
# ----------------------------------------------------------------------
@pytest.mark.parametrize("bad", [
    "bad", "", "A" * 64, "a" * 63, "a" * 65, "g" * 64, " " + "a" * 63, None, 123,
    b"a" * 64, ["a"] * 64], ids=repr)
def test_identity_rejects_invalid_key(bad):
    with pytest.raises(ValueError):
        AcmIdentity(bad)


def test_identity_repr_str_format_never_contain_the_key():
    key = "0123456789abcdef" * 4
    identity = AcmIdentity(key)
    shown = [repr(identity), str(identity), "%s" % identity, "%r" % identity,
             "{}".format(identity), "%s" % [identity], repr({"i": identity}),
             "%s" % (identity,)]
    for text in shown:
        assert key not in text
        assert hashlib.sha256(key.encode()).hexdigest() not in text
        assert identity.check_code in text


# Round 2 (review 7a, hunk C): regex kết thúc bằng \Z - "\n" cuối không còn lọt qua.
@pytest.mark.parametrize("bad", ["a" * 64 + "\n", "a" * 64 + "\n\n", "a" * 64 + "\r\n",
                                 "a" * 63 + "\n"], ids=repr)
def test_identity_rejects_a_key_with_trailing_newline(bad):
    with pytest.raises(ValueError):
        AcmIdentity(bad)


@pytest.mark.parametrize("value", ["edge_01\n", "a\n", "edge_01\r\n", "edge_01\n\n"], ids=repr)
def test_code_hint_rejects_trailing_newline(value):
    assert code_hint(value) is None


def test_stored_key_with_trailing_newline_counts_as_corrupt(tmp_path, caplog):
    stored = "a" * 64 + "\n"
    st = Store(tmp_path / "nl.db")
    st.kv_set(KV_KEY, json.dumps(stored))

    with caplog.at_level(logging.DEBUG, logger="edge.acm_identity"):
        identity = load_or_create_identity(st)

    assert identity.key != "a" * 64 and re.fullmatch(r"[0-9a-f]{64}", identity.key)
    assert st.kv_get(KV_KEY) == identity.key
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert ("a" * 64) not in " ".join(r.getMessage() for r in caplog.records)


def test_stored_key_without_newline_is_still_reused(tmp_path):
    st = Store(tmp_path / "ok2.db")
    st.kv_set(KV_KEY, json.dumps("a" * 64))

    assert load_or_create_identity(st).key == "a" * 64


def test_identity_has_no_dict_that_could_be_dumped():
    identity = AcmIdentity("a" * 64)
    assert not hasattr(identity, "__dict__")


# ----------------------------------------------------------------------
# Sanitizer + code_hint
# ----------------------------------------------------------------------
def test_sanitize_name_cuts_to_64_and_contact_to_128_after_strip():
    assert sanitize_name("x" * 100) == "x" * NAME_MAX
    assert sanitize_name("  " + "x" * 70) == "x" * NAME_MAX
    assert sanitize_contact("y" * 300) == "y" * CONTACT_MAX
    assert sanitize_name("x" * 64) == "x" * 64
    assert NAME_MAX == 64 and CONTACT_MAX == 128


@pytest.mark.parametrize("raw", [
    "ab\x00cd", "ab\ncd", "ab\tcd", "ab\x1bcd", "ab​cd", "ab\x7fcd", "ab cd",
    "ab\u0085cd"], ids=repr)
def test_sanitizers_drop_non_printable_characters(raw):
    for fn, limit in ((sanitize_name, NAME_MAX), (sanitize_contact, CONTACT_MAX)):
        out = fn(raw)
        assert out == "abcd"
        assert _odoo_clean(out, limit) == out         # Odoo sẽ KHÔNG từ chối


def test_sanitizers_keep_unicode_printable_text():
    assert sanitize_name("  Chuyền 1 - Đà Nẵng ") == "Chuyền 1 - Đà Nẵng"


@pytest.mark.parametrize("value", [None, 123, b"abc", ["a"], {"a": 1}])
def test_sanitizers_non_string_become_empty(value):
    assert sanitize_name(value) == ""
    assert sanitize_contact(value) == ""


@pytest.mark.parametrize("raw", ["x" * 500, "\x00" * 10 + "ok" + "\x01" * 300, " " * 80 + "ok"])
def test_sanitized_output_is_always_accepted_by_odoo_clean(raw):
    assert _odoo_clean(sanitize_name(raw), 64) is not None
    assert _odoo_clean(sanitize_contact(raw), 128) is not None


@pytest.mark.parametrize("value,expected", [
    ("edge_01", "edge_01"), ("a", "a"), ("a" * 64, "a" * 64), ("line_2b", "line_2b"),
])
def test_code_hint_returns_codes_odoo_accepts(value, expected):
    assert code_hint(value) == expected


@pytest.mark.parametrize("value", [
    "EDGE-1A2B3C4D", "EDGE-ABCDEF12", "", "a" * 65, "1abc", "_abc", "Edge", "a-b", "a b",
    "a.b", None, 5, b"abc"], ids=repr)
def test_code_hint_rejects_codes_odoo_would_not_accept(value):
    assert code_hint(value) is None


# ----------------------------------------------------------------------
# machine_info / _machine_id / _lan_ip
# ----------------------------------------------------------------------
def test_machine_info_has_exactly_the_four_fields_odoo_reads(monkeypatch):
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "mid-1")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "10.0.0.7")
    monkeypatch.setattr(socket, "gethostname", lambda: "plant-edge")

    info = machine_info()

    assert info == {"hostname": "plant-edge", "machine_id": "mid-1", "lan_ip": "10.0.0.7",
                    "version": EDGE_VERSION}


def test_machine_info_sanitises_and_bounds_hostname(monkeypatch):
    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "")
    monkeypatch.setattr(socket, "gethostname", lambda: "ho\x00st\nname" + "z" * 400)

    host = machine_info()["hostname"]

    assert host.startswith("hostname")
    assert len(host) == HOSTNAME_MAX
    assert _odoo_clean(host, 253) == host


def test_machine_info_survives_gethostname_oserror(monkeypatch):
    def boom():
        raise OSError("no hostname")

    monkeypatch.setattr(acm_identity, "_machine_id", lambda: "")
    monkeypatch.setattr(acm_identity, "_lan_ip", lambda: "")
    monkeypatch.setattr(socket, "gethostname", boom)

    assert machine_info()["hostname"] == ""


def test_machine_info_version_is_a_printable_short_string():
    # Không patch hostname/lan_ip: chỉ kiểm `version`, nên vá hai hàm chạm mạng.
    assert 0 < len(EDGE_VERSION) <= 32
    assert _odoo_clean(EDGE_VERSION, 32) == EDGE_VERSION


def _id_files(monkeypatch, tmp_path, *contents):
    paths = []
    for i, content in enumerate(contents):
        p = tmp_path / ("mid%d" % i)
        if content is not None:
            p.write_bytes(content)
        paths.append(str(p))                 # content None -> file không tồn tại
    monkeypatch.setattr(acm_identity, "_MACHINE_ID_PATHS", tuple(paths))


def test_machine_id_is_sanitised_and_bounded(tmp_path, monkeypatch):
    _id_files(monkeypatch, tmp_path, ("ab\x01cd\x7f" + "f" * 200 + "\n").encode())

    value = acm_identity._machine_id()

    assert value.startswith("abcd")
    assert "\x01" not in value
    assert len(value) == MACHINE_ID_MAX
    assert _odoo_clean(value, 64) == value


def test_machine_id_falls_through_missing_empty_and_undecodable_files(tmp_path, monkeypatch):
    _id_files(monkeypatch, tmp_path, None, b"\n", b"\xff\xfe\x00bad", b"good-id\n")

    assert acm_identity._machine_id() == "good-id"


def test_machine_id_empty_when_no_file_usable(tmp_path, monkeypatch):
    _id_files(monkeypatch, tmp_path, None, b"")

    assert acm_identity._machine_id() == ""


def test_machine_id_reads_only_the_first_line(tmp_path, monkeypatch):
    _id_files(monkeypatch, tmp_path, b"first\nsecond\n")

    assert acm_identity._machine_id() == "first"


class _FakeSock:
    """socket UDP giả: ghi lại địa chỉ connect, đóng hay chưa."""
    instances = []

    def __init__(self, family=None, type_=None, ip="192.168.1.50", connect_error=None,
                 sockname=None):
        self.family, self.type = family, type_
        self.ip, self.connect_error, self.sockname = ip, connect_error, sockname
        self.connected_to = None
        self.closed = False
        _FakeSock.instances.append(self)


def _fake_socket_module(monkeypatch, ip="192.168.1.50", connect_error=None, sockname=None,
                        ctor_error=None):
    _FakeSock.instances = []

    class Sock(_FakeSock):
        def __init__(self, family=None, type_=None):
            if ctor_error is not None:
                raise ctor_error
            super().__init__(family, type_, ip, connect_error, sockname)

        def connect(self, addr):
            self.connected_to = addr
            if self.connect_error is not None:
                raise self.connect_error

        def getsockname(self):
            return (self.ip if self.sockname is None else self.sockname, 54321)

        def close(self):
            self.closed = True

    fake = types.SimpleNamespace(socket=Sock, AF_INET=socket.AF_INET,
                                 SOCK_DGRAM=socket.SOCK_DGRAM, gethostname=socket.gethostname)
    monkeypatch.setattr(acm_identity, "socket", fake)


def test_lan_ip_returns_the_outgoing_interface_address_and_closes_the_socket(monkeypatch):
    _fake_socket_module(monkeypatch, ip="192.168.1.50")

    assert acm_identity._lan_ip() == "192.168.1.50"

    (sock,) = _FakeSock.instances
    assert sock.type == socket.SOCK_DGRAM and sock.family == socket.AF_INET
    assert sock.closed
    # Chỉ "connect" UDP tới TEST-NET-1 (RFC 5737) - không gửi gói nào, không tới host thật.
    host, port = sock.connected_to
    assert host.startswith("192.0.2.") and isinstance(port, int)


@pytest.mark.parametrize("ip", ["127.0.0.1", "127.5.4.3", "0.0.0.0"])
def test_lan_ip_loopback_and_unspecified_become_empty(monkeypatch, ip):
    _fake_socket_module(monkeypatch, ip=ip)

    assert acm_identity._lan_ip() == ""
    assert _FakeSock.instances[0].closed


def test_lan_ip_oserror_on_connect_becomes_empty_and_still_closes(monkeypatch):
    _fake_socket_module(monkeypatch, connect_error=OSError("Network is unreachable"))

    assert acm_identity._lan_ip() == ""
    assert _FakeSock.instances[0].closed


def test_lan_ip_oserror_creating_socket_becomes_empty(monkeypatch):
    _fake_socket_module(monkeypatch, ctor_error=OSError("no sockets"))

    assert acm_identity._lan_ip() == ""


def test_lan_ip_garbage_sockname_becomes_empty(monkeypatch):
    _fake_socket_module(monkeypatch, sockname="not-an-ip")

    assert acm_identity._lan_ip() == ""
