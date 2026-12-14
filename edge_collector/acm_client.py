# -*- coding: utf-8 -*-
"""Client HTTP gọi /pcm/v2/edge/{register,status,nodes,leave} của Odoo V2 (pcm_ppd_pod).

Mẫu: smt_client.py. Mọi route là Odoo JSON-RPC 2.0 (`{"jsonrpc","method":"call","params"}`);
lỗi nghiệp vụ nằm TRONG HTTP 200 dưới dạng `result = {"ok": false, "error": "..."}` (hoặc
một `error` JSON-RPC khi Odoo bắn exception). Hợp đồng đọc từ pcm_core/controllers/enroll.py.

Nguyên tắc:
- Fail-closed: EDGE_ACM_URL rỗng/không phải https thuần -> KHÔNG gửi gì (kind "config").
  URL được chuẩn hóa lại MỖI lần gọi bằng normalize_acm_url (không tin giá trị đã nạp),
  và mọi chỗ dựng httpx.URL/request nằm trong khối bắt httpx.InvalidURL.
- Khóa edge nằm trong body của /register, /status, /nodes, /leave và là mật khẩu MQTT của
  hub -> không ghi log params/body/URL, không đưa nội dung lỗi thô của Odoo (có thể là
  traceback) vào log hay kết quả: chỉ một mã ngắn đã biết hoặc "unrecognised".
- Không theo redirect (một 30x sang http:// sẽ gửi khóa dạng rõ).
- User-Agent giống trình duyệt: WAF của fleet có thể chặn `python-httpx` (giả thuyết H3,
  kiểm ở bước 8).
- mqtt.url chỉ nhận scheme wss (khóa đi ra làm mật khẩu MQTT).
"""
import json
import logging
import re
from dataclasses import dataclass, field
from typing import Optional

import httpx

from .acm_identity import (
    AcmIdentity, EDGE_VERSION, code_hint, machine_info, sanitize_contact, sanitize_name)
from .config import normalize_acm_url, normalize_hub_url, settings

_logger = logging.getLogger("edge.acm_client")

ROUTE_REGISTER = "/pcm/v2/edge/register"
ROUTE_STATUS = "/pcm/v2/edge/status"
ROUTE_NODES = "/pcm/v2/edge/nodes"
ROUTE_LEAVE = "/pcm/v2/edge/leave"

# Giới hạn của /nodes phía Odoo (pcm_node_announce MAX_BATCH / MAX_SERIALS).
MAX_NODES_PER_CALL = 50
MAX_SERIALS = 5000

_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=5.0)
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36 edge_collector/%s" % EDGE_VERSION)

# Kết quả của một lần gọi.
KIND_OK = "ok"                # Odoo trả kết quả hợp lệ
KIND_UNKNOWN = "unknown"      # Odoo không biết khóa này (pending bị xóa sau 24 h) -> đăng ký lại
KIND_TRANSIENT = "transient"  # tạm thời: mạng, 429, >= 500, 403 (WAF), "busy", "too many requests"
KIND_REFUSED = "refused"      # Odoo từ chối dứt khoát (request sai / chưa active / hub URL không wss)
KIND_FAILED = "failed"        # lỗi không nhận ra: người gọi phải lùi lại, KHÔNG lặp nhanh
KIND_CONFIG = "config"        # EDGE_ACM_URL rỗng/hỏng: không có request nào được gửi

# Cụm từ lỗi Odoo trả trong result.error (enroll.py `_refuse`) - phân loại theo bảng cố định.
_TRANSIENT_ERRORS = frozenset(("too many requests, try again later", "busy"))
# Mã lỗi KIND_REFUSED mà người gọi cần phân biệt (vòng đăng ký 7b so sánh bằng hằng số, không
# so chuỗi tự do): ERR_NOT_ACTIVE = edge chưa được duyệt (khôi phục được qua /status);
# ERR_HUB_URL = edge ĐÃ active nhưng Odoo trả hub URL không dùng được -> KHÔNG đăng ký lại.
ERR_NOT_ACTIVE = "not active"
ERR_HUB_URL = "hub url not wss"
_REFUSED_ERRORS = frozenset((
    "invalid key", "check code does not match the key", "invalid name", "invalid contact",
    ERR_NOT_ACTIVE, "invalid node list"))
_REFUSED_PREFIX = "invalid machine field"

_STATES = frozenset(("pending", "active", "rejected", "revoked"))
_ACTIVE_CODE_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}\Z")   # \Z: `$` còn nhận một "\n" cuối
_TEXT_MAX = 200
# Sàn chờ cho rate-limit/WAF/"busy" (xem AcmResult.retry_after_s) và trần cho Retry-After.
RATE_LIMIT_FLOOR_S = 600.0
RETRY_AFTER_MAX_S = 3600.0


def _retry_after_header(response: httpx.Response) -> float:
    """Retry-After dạng số giây (bỏ qua dạng ngày HTTP), trong [0, RETRY_AFTER_MAX_S]."""
    raw = response.headers.get("Retry-After", "")
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return 0.0
    if value != value or value < 0:        # NaN / âm
        return 0.0
    return min(value, RETRY_AFTER_MAX_S)


@dataclass(frozen=True)
class AcmStatus:
    """Câu trả lời của /register và /status (đã kiểm tra)."""
    state: str                   # pending | active | rejected | revoked
    code: str = ""               # mã edge Odoo gán khi duyệt (rỗng khi chưa duyệt)
    name: str = ""
    note: str = ""
    hub_url: str = ""            # wss://... khi state == active

    def __repr__(self) -> str:
        return "AcmStatus(state=%s, code=%s)" % (self.state, self.code)


@dataclass(frozen=True)
class AcmResult:
    kind: str
    error: str = ""              # mã ngắn đã biết - KHÔNG phải nội dung thô của Odoo
    status_code: Optional[int] = None
    # result thô của Odoo (nodes/leave) - KHÔNG nằm trong repr để lỡ log cả object cũng không lộ.
    data: dict = field(default_factory=dict, repr=False)
    status: Optional[AcmStatus] = None             # register/status khi kind == ok
    # Thời gian TỐI THIỂU (giây) người gọi phải chờ trước khi gọi lại cùng route; 0 = dùng
    # backoff thường. > 0 cho rate-limit/WAF/"busy": mỗi /register tốn 1 trong 10 lượt/giờ/IP
    # của Odoo và sau nginx mọi edge dùng chung một bucket - thử lại nhanh sẽ khóa cả các
    # edge khác (reviewer 7a). Bước 7b: register MỘT lần, chỉ gọi lại sau `unknown` từ /status
    # hoặc sau khoảng chờ này; thăm dò bằng /status (không bị rate-limit).
    retry_after_s: float = 0.0

    @property
    def ok(self) -> bool:
        return self.kind == KIND_OK


def _text(value) -> str:
    if not isinstance(value, str):
        return ""
    return "".join(c for c in value if c.isprintable()).strip()[:_TEXT_MAX]


def _classify_refusal(error) -> AcmResult:
    if error == "unknown":
        return AcmResult(KIND_UNKNOWN, error="unknown")
    if isinstance(error, str):
        if error in _TRANSIENT_ERRORS:
            return AcmResult(KIND_TRANSIENT, error=error, retry_after_s=RATE_LIMIT_FLOOR_S)
        if error in _REFUSED_ERRORS or error.startswith(_REFUSED_PREFIX):
            # Chỉ trả phần tiền tố cố định (phần sau có thể chứa tên trường do Odoo ghép).
            return AcmResult(KIND_REFUSED, error=(
                _REFUSED_PREFIX if error.startswith(_REFUSED_PREFIX) else error))
    return AcmResult(KIND_FAILED, error="unrecognised")


def _parse_status(result: dict) -> AcmResult:
    state = result.get("status")
    if not isinstance(state, str) or state not in _STATES:
        return AcmResult(KIND_FAILED, error="unrecognised status")
    code = result.get("code")
    code = code if isinstance(code, str) else ""
    hub_url = ""
    if state == "active":
        if not _ACTIVE_CODE_RE.fullmatch(code):
            return AcmResult(KIND_FAILED, error="active without a valid code")
        mqtt = result.get("mqtt")
        raw_url = mqtt.get("url") if isinstance(mqtt, dict) else None
        hub_url = normalize_hub_url(raw_url)
        if not hub_url:
            # Khóa edge sẽ là mật khẩu MQTT: chỉ wss://. Không in URL (có thể chứa
            # user:password); chỉ nói lý do.
            _logger.warning("acm: Odoo trả mqtt.url không phải wss:// hợp lệ - không kết nối hub")
            return AcmResult(KIND_REFUSED, error=ERR_HUB_URL)
    elif code and not _ACTIVE_CODE_RE.fullmatch(code):
        code = ""
    return AcmResult(KIND_OK, status=AcmStatus(
        state=state, code=code, name=_text(result.get("name")),
        note=_text(result.get("note")), hub_url=hub_url))


class AcmClient:
    def __init__(self, transport: Optional[httpx.AsyncBaseTransport] = None):
        """`transport`: chỉ để test (httpx.MockTransport). httpx.AsyncClient được tạo lười
        ở lần gọi đầu, trong khối bắt lỗi URL/cấu hình - __init__ không bao giờ ném."""
        self._transport = transport
        self._client: Optional[httpx.AsyncClient] = None
        self._next_id = 0

    async def aclose(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    # ------------------------------------------------------------------
    # API
    # ------------------------------------------------------------------
    async def register(self, identity: AcmIdentity) -> AcmResult:
        """Xin tham gia. Idempotent theo khóa. name/contact/code_hint đọc lúc GỌI
        (hot-reload được), không sao chép vào định danh đã lưu."""
        machine = machine_info()
        name = (sanitize_name(settings.acm_name) or sanitize_name(settings.edge_name)
                or sanitize_name(machine["hostname"]) or "edge_collector")
        params = {
            "key": identity.key,
            "name": name,
            "contact": sanitize_contact(settings.acm_contact),
            "check_code": identity.check_code,
            "machine": machine,
        }
        hint = code_hint(settings.edge_code)
        if hint:
            params["code_hint"] = hint
        return await self._call(ROUTE_REGISTER, params, status=True)

    async def status(self, identity: AcmIdentity) -> AcmResult:
        return await self._call(ROUTE_STATUS, {"key": identity.key}, status=True)

    async def nodes(self, identity: AcmIdentity, serials: list, nodes: list) -> AcmResult:
        if len(serials) > MAX_SERIALS or len(nodes) > MAX_NODES_PER_CALL:
            return AcmResult(KIND_REFUSED, error="node list too large")
        return await self._call(
            ROUTE_NODES, {"key": identity.key, "serials": serials, "nodes": nodes})

    async def leave(self, identity: AcmIdentity, to: str) -> AcmResult:
        return await self._call(ROUTE_LEAVE, {"key": identity.key, "to": _text(to)})

    # ------------------------------------------------------------------
    # Lõi
    # ------------------------------------------------------------------
    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=_TIMEOUT, follow_redirects=False, transport=self._transport)
        return self._client

    async def _call(self, route: str, params: dict, status: bool = False) -> AcmResult:
        """Không bao giờ ném (trừ CancelledError): vòng đăng ký ở 7b không được chết âm thầm
        vì lỗi môi trường - SSL_CERT_FILE trỏ file không có (FileNotFoundError/SSLError lúc
        dựng httpx.AsyncClient), HTTPS_PROXY=socks5:// thiếu socksio (ImportError), body JSON
        lồng sâu (RecursionError)... Chỉ log TÊN lớp lỗi, không log str(e) (có thể chứa đường
        dẫn/URL proxy có mật khẩu)."""
        base = normalize_acm_url(settings.acm_url)
        if not base:
            return AcmResult(KIND_CONFIG, error="EDGE_ACM_URL empty or not https")
        try:
            return await self._call_checked(base, route, params, status)
        except Exception as e:                                       # noqa: BLE001
            _logger.warning("acm: lỗi nội bộ khi gọi %s: %s", route, type(e).__name__)
            return AcmResult(KIND_FAILED, error="internal: %s" % type(e).__name__)

    async def _call_checked(self, base: str, route: str, params: dict,
                            status: bool) -> AcmResult:
        self._next_id += 1
        try:
            body = json.dumps(
                {"jsonrpc": "2.0", "method": "call", "params": params, "id": self._next_id},
                allow_nan=False, separators=(",", ":")).encode()
        except (TypeError, ValueError):
            return AcmResult(KIND_REFUSED, error="payload not serializable")
        try:
            url = httpx.URL(base + route)
            request = self._get_client().build_request(
                "POST", url, content=body,
                headers={"Content-Type": "application/json", "Accept": "application/json",
                         "User-Agent": BROWSER_USER_AGENT})
        except (httpx.InvalidURL, UnicodeError, ValueError):
            # Có host mà httpx từ chối (fullwidth/zero-width...) - lọt qua bộ chuẩn hóa chữ.
            _logger.warning("acm: EDGE_ACM_URL không dùng được với httpx - không gửi request")
            return AcmResult(KIND_CONFIG, error="EDGE_ACM_URL rejected by httpx")
        try:
            response = await self._get_client().send(request)
        except (httpx.HTTPError, httpx.StreamError, OSError) as e:
            _logger.info("acm: không tới được %s: %s", route, type(e).__name__)
            return AcmResult(KIND_TRANSIENT, error="connection: %s" % type(e).__name__)
        return self._unwrap(route, response, status)

    @staticmethod
    def _unwrap(route: str, response: httpx.Response, status: bool) -> AcmResult:
        code = response.status_code
        if code == 429 or code >= 500 or code == 403:
            _logger.info("acm: %s trả HTTP %s (tạm thời)", route, code)
            wait = _retry_after_header(response)
            if code in (429, 403):          # rate-limit / WAF: chờ lâu, không thử dồn
                wait = max(wait, RATE_LIMIT_FLOOR_S)
            return AcmResult(KIND_TRANSIENT, error="http %d" % code, status_code=code,
                             retry_after_s=wait)
        if code != 200:
            _logger.warning("acm: %s trả HTTP %s", route, code)
            return AcmResult(KIND_FAILED, error="http %d" % code, status_code=code)
        try:
            body = response.json()
        except ValueError:
            _logger.warning("acm: %s trả nội dung không phải JSON", route)
            return AcmResult(KIND_FAILED, error="not json", status_code=code)
        if not isinstance(body, dict):
            return AcmResult(KIND_FAILED, error="unexpected body", status_code=code)
        if body.get("error"):
            # Exception phía Odoo: nội dung (traceback) KHÔNG được log hay trả ra.
            _logger.warning("acm: %s: Odoo báo lỗi JSON-RPC", route)
            return AcmResult(KIND_FAILED, error="rpc error", status_code=code)
        result = body.get("result")
        if not isinstance(result, dict):
            return AcmResult(KIND_FAILED, error="no result", status_code=code)
        if result.get("ok") is False:
            refusal = _classify_refusal(result.get("error"))
            if refusal.kind == KIND_FAILED:
                _logger.warning("acm: %s bị từ chối với lý do không nhận ra", route)
            return AcmResult(refusal.kind, error=refusal.error, status_code=code,
                             retry_after_s=refusal.retry_after_s)
        if status:
            parsed = _parse_status(result)
            return AcmResult(parsed.kind, error=parsed.error, status_code=code,
                             status=parsed.status)
        return AcmResult(KIND_OK, status_code=code, data=result)
