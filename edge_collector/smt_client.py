# -*- coding: utf-8 -*-
"""Client HTTP gọi /smt/api/v1/* của coasia_smt_ingest (Odoo 17, KHÔNG có
pcm_base) - hợp đồng chốt 2026-10-26 với session coasia-odoo, xem vault
Features/SMT-Event-Uplink-Contract.

Ký HMAC-SHA256 từng request bằng EDGE_SMT_KEY, chuỗi ký GIỐNG HỆT chiều
downlink (inbound_api._downlink_string_to_sign):
    METHOD \\n path \\n ts \\n nonce \\n sha256_hex(body)
path là route không kèm prefix của EDGE_MAIN_URL, không có query string. ts = giây epoch theo giờ ODOO (giờ edge + clock_offset_s,
site khách không chắc có NTP; Odoo chỉ nhận lệch <= 30s).

Chỉ chấp nhận https:// (trừ khi EDGE_SMT_ALLOW_HTTP): /config không chống
replay và phản hồi không được ký - qua http ai bắt được gói là đọc/giả được
danh sách máy mà edge sẽ kết nối tới.
"""
import datetime
import email.utils
import hashlib
import hmac
import json
import logging
import time
import uuid
from typing import Optional

import httpx

from .config import settings
from .odoo_client import OdooClient

_logger = logging.getLogger("edge.smt_client")

_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=5.0)


def string_to_sign(method: str, path: str, ts: str, nonce: str, body: bytes) -> bytes:
    return ("%s\n%s\n%s\n%s\n%s" % (
        method.upper(), path, ts, nonce, hashlib.sha256(body).hexdigest())).encode()


class SmtClient:
    def __init__(self):
        self._client = httpx.AsyncClient(base_url=settings.main_url, timeout=_TIMEOUT)
        # giờ Odoo - giờ edge (giây), cập nhật sau MỌI phản hồi có
        # server_time_ms (ưu tiên, mili giây) hoặc header Date.
        self.clock_offset_s = 0.0

    def refresh_base_url(self) -> None:
        """Như OdooClient.refresh_base_url - gọi sau khi /setup đổi EDGE_MAIN_URL."""
        self._client.base_url = settings.main_url

    async def aclose(self):
        await self._client.aclose()

    @staticmethod
    def config_error() -> Optional[str]:
        """Lý do KHÔNG được gửi (thiếu khóa, URL không phải https), None khi ổn."""
        if not settings.smt_key:
            return "thiếu EDGE_SMT_KEY"
        if not settings.main_url.startswith("https://") and not settings.smt_allow_http:
            return "EDGE_MAIN_URL phải là https:// (hoặc bật EDGE_SMT_ALLOW_HTTP cho dev)"
        return None

    def now(self) -> float:
        """Giờ hiện tại theo đồng hồ Odoo (giây epoch)."""
        return time.time() + self.clock_offset_s

    async def post(self, path: str, body: bytes) -> dict:
        """POST body (đã serialize) có ký. Luôn trả dict có "ok" và
        "status_code" (None khi lỗi mạng) - không raise lỗi mạng."""
        reason = self.config_error()
        if reason:
            return {"ok": False, "error": reason, "status_code": None}
        request = self._client.build_request(
            "POST", path, content=body, headers={"Content-Type": "application/json"})
        ts = str(int(self.now()))
        nonce = uuid.uuid4().hex
        # Ký ĐÚNG route (/smt/api/v1/...), KHÔNG phải request.url.path: khi
        # EDGE_MAIN_URL có prefix (https://h/odoo), proxy bỏ prefix trước khi
        # tới Odoo (Odoo 17 không tự phục vụ sub-path) nên Odoo kiểm chữ ký
        # trên path không prefix - ký path có prefix thì 401 vĩnh viễn.
        sig = hmac.new(settings.smt_key.encode(),
                       string_to_sign("POST", path, ts, nonce, body),
                       hashlib.sha256).hexdigest()
        request.headers.update({"X-Edge-Code": settings.edge_code, "X-Edge-Ts": ts,
                                "X-Edge-Nonce": nonce, "X-Edge-Sig": sig})
        t0 = time.time()
        try:
            r = await self._client.send(request)
        except httpx.HTTPError as e:
            _logger.info("Odoo SMT không tới được POST %s: %s", path, e)
            return {"ok": False, "error": str(e), "status_code": None}
        t1 = time.time()
        res = OdooClient._parse(r)
        self._note_server_clock(r, res, (t0 + t1) / 2)
        res["status_code"] = r.status_code
        return res

    async def post_json(self, path: str, payload: dict) -> dict:
        return await self.post(path, json.dumps(payload, allow_nan=False).encode())

    def _note_server_clock(self, r: httpx.Response, res: dict, local_mid: float) -> None:
        server_ms = res.get("server_time_ms")
        if isinstance(server_ms, int) and not isinstance(server_ms, bool) and server_ms > 0:
            self.clock_offset_s = server_ms / 1000.0 - local_mid
            return
        raw = r.headers.get("Date")
        if not raw:
            return
        try:
            dt = email.utils.parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            _logger.debug("header Date không đọc được: %r", raw)
            return
        if dt.tzinfo is None:
            # HTTP Date luôn là UTC - xem OdooClient._note_server_clock.
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        self.clock_offset_s = dt.timestamp() - local_mid
