# -*- coding: utf-8 -*-
"""Định danh của edge với Odoo V2 (profile acm): khóa edge, mã kiểm tra, thông tin máy.

Odoo V2 không cấp khóa cho edge như pcm_base - edge TỰ SINH khóa 64 hex rồi xin
tham gia (`/pcm/v2/edge/register`); kỹ sư so MÃ KIỂM TRA hiển thị trên màn hình edge
với hộp thoại duyệt của Odoo trước khi bấm duyệt. Odoo chỉ giữ sha256 của khóa.
Khóa cũng là mật khẩu MQTT của hub, nên KHÔNG BAO GIỜ được ghi log, trả ra
/healthz, /ops, /setup (chỉ mã kiểm tra được hiển thị).

Công thức mã kiểm tra phải khớp từng byte với Odoo (pcm_core/models/pcm_edge_enroll.py
`compute_check_code`) và với acm-edge (internal/identity/identity.go `CheckCode`).
"""
import hashlib
import ipaddress
import json
import logging
import re
import secrets
import socket
from typing import Optional

_logger = logging.getLogger("edge.acm_identity")

# `\Z` (không phải `$`): `$` còn nhận một "\n" ở cuối.
KEY_RE = re.compile(r"^[0-9a-f]{64}\Z")
CHECK_PREFIX = b"acm-edge-check:"
# Mã edge Odoo nhận làm `code_hint` (pcm_core/models/tools.py KEY_RE, tối đa 64 ký tự).
CODE_HINT_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}\Z")
# Khóa kv lưu khóa edge. Lưu bằng json.dumps(chuỗi): kv_get luôn json.loads, nên một
# chuỗi hex thuần như "1"*64 hay "1e555..." sẽ đọc lại thành SỐ nếu lưu trần.
KV_KEY = "acm_edge_key"
# Cùng giá trị mặc định với OdooClient.hello(version=...).
EDGE_VERSION = "0.1.0"

# Giới hạn Odoo kiểm trong /register (controllers/enroll.py `_clean`): vượt hoặc có ký
# tự không in được là Odoo TỪ CHỐI cả request, nên phía edge phải cắt/lọc trước.
NAME_MAX = 64
CONTACT_MAX = 128
HOSTNAME_MAX = 253
MACHINE_ID_MAX = 64
VERSION_MAX = 32

_MACHINE_ID_PATHS = ("/etc/machine-id", "/var/lib/dbus/machine-id")
# Địa chỉ TEST-NET-1 (RFC 5737): connect() UDP chỉ chọn giao diện đi ra, KHÔNG gửi gói nào.
_LAN_PROBE_ADDR = ("192.0.2.1", 9)


def compute_check_code(key: str) -> str:
    """sha256(b"acm-edge-check:" + key)[:4] big-endian % 10**6, dạng "NNN-NNN"."""
    digest = hashlib.sha256(CHECK_PREFIX + key.encode("ascii")).digest()
    number = int.from_bytes(digest[:4], "big") % 1000000
    return "%03d-%03d" % (number // 1000, number % 1000)


class AcmIdentity:
    """Khóa edge + mã kiểm tra. repr/str không bao giờ chứa khóa (lỡ log nhầm cả object)."""
    __slots__ = ("key", "check_code")

    def __init__(self, key: str):
        if not isinstance(key, str) or not KEY_RE.match(key):
            raise ValueError("khóa edge không hợp lệ")
        self.key = key
        self.check_code = compute_check_code(key)

    def __repr__(self) -> str:
        return "AcmIdentity(check_code=%s)" % self.check_code

    __str__ = __repr__


def load_or_create_identity(store) -> AcmIdentity:
    """Đọc khóa đã lưu; chưa có (hoặc hỏng) thì sinh khóa mới rồi lưu bền.

    Chỉ trả về sau khi đã ĐỌC LẠI được đúng khóa vừa ghi: một khóa không lưu được sẽ
    mất sau restart và để lại một yêu cầu `pending` mồ côi trong Odoo. Lỗi ghi
    (đĩa đầy...) được ném lên cho người gọi ghi log."""
    raw = store.kv_get(KV_KEY)
    if isinstance(raw, str) and KEY_RE.match(raw):
        return AcmIdentity(raw)
    if raw is not None:
        # Không in giá trị (có thể là một khóa bị hỏng).
        _logger.warning("acm: khóa edge đã lưu không hợp lệ - sinh khóa mới "
                        "(edge sẽ xin duyệt lại trong Odoo)")
    key = secrets.token_hex(32)
    store.kv_set(KV_KEY, json.dumps(key))
    if store.kv_get(KV_KEY) != key:
        raise RuntimeError("acm: không lưu bền được khóa edge")
    _logger.info("acm: đã sinh khóa edge mới")
    return AcmIdentity(key)


def _printable(value, limit: int) -> str:
    """Chuỗi in được, đã strip, cắt đúng `limit` ký tự (Odoo từ chối ký tự không in được)."""
    if not isinstance(value, str):
        return ""
    return "".join(c for c in value if c.isprintable()).strip()[:limit]


def sanitize_name(value) -> str:
    return _printable(value, NAME_MAX)


def sanitize_contact(value) -> str:
    return _printable(value, CONTACT_MAX)


def code_hint(edge_code) -> Optional[str]:
    """EDGE_CODE nếu Odoo nhận được làm gợi ý mã, ngược lại None (không gửi)."""
    if isinstance(edge_code, str) and CODE_HINT_RE.match(edge_code):
        return edge_code
    return None


def _machine_id() -> str:
    for path in _MACHINE_ID_PATHS:
        try:
            with open(path, encoding="ascii") as fh:
                value = fh.readline().strip()
        except (OSError, UnicodeDecodeError):
            continue
        if value:
            return _printable(value, MACHINE_ID_MAX)
    return ""      # Android/macOS/... không có: Odoo chấp nhận rỗng


def _lan_ip() -> str:
    """IPv4 của giao diện đi ra mạng LAN, hoặc "" (không gửi gói nào ra ngoài)."""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.connect(_LAN_PROBE_ADDR)
            ip = sock.getsockname()[0]
        finally:
            sock.close()
        addr = ipaddress.ip_address(ip)
    except (OSError, ValueError):
        return ""
    if addr.is_loopback or addr.is_unspecified:
        return ""
    return str(addr)


def machine_info() -> dict:
    """`machine` của /register: hiển thị cho kỹ sư để nhận ra đúng máy."""
    try:
        hostname = socket.gethostname()
    except OSError:
        hostname = ""
    return {
        "hostname": _printable(hostname, HOSTNAME_MAX),
        "machine_id": _machine_id(),
        "lan_ip": _lan_ip(),
        "version": _printable(EDGE_VERSION, VERSION_MAX),
    }
