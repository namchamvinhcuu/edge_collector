# -*- coding: utf-8 -*-
"""Đường gửi lên hub Odoo V2 (pcm_ppd_pod) - profile EDGE_UPLINK_PROFILE=acm.

KHUNG (plan acm-edge-upgrade, bước 6): chỉ có vòng đời start/stop/status, KHÔNG
mở kết nối nào và không gửi request nào. Các phần còn lại được thêm dần ở các
bước sau (xem vault Features/ACM-V2-Edge-Uplink-Design): định danh + đăng ký
/pcm/v2/edge/* (bước 7), cấu hình nguồn cục bộ (9), thông báo node (10), outbox
`acm_outbox` + kết nối hub MQTT-over-WSS (11-12), lệnh `_down` (15).

Fail-closed: EDGE_ACM_URL rỗng -> profile acm không làm gì cả.
"""
import logging

from .config import settings
from .store import Store

_logger = logging.getLogger("edge.acm_uplink")


class AcmUplink:
    def __init__(self, store: Store):
        self.store = store

    async def start(self) -> None:
        if not settings.acm_url:
            _logger.warning("profile acm: EDGE_ACM_URL rỗng - không kết nối tới Odoo V2 "
                            "(đặt URL https:// trên /setup rồi restart)")
            return
        _logger.info("profile acm: khung đã khởi động (chưa có kết nối hub)")

    async def stop(self) -> None:
        return None

    def status(self) -> dict:
        """Chỉ số đếm/trạng thái (không chứa khóa, URL hay nội dung lỗi) - dùng cho /healthz."""
        return {"state": "configured" if settings.acm_url else "disabled"}
