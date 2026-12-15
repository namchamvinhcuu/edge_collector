# -*- coding: utf-8 -*-
"""Đọc trường chất lượng `q` do bên ngoài gửi (node HTTP, MQTT consumer, payload của nguồn MQTT).

Module nhỏ không phụ thuộc fastapi/paho/store để cả node_api, mqtt_consumer và drivers dùng chung.
"""
import logging
import time
from typing import Optional

# Giữ tên logger cũ của node_api: cấu hình log/caplog của người vận hành không đổi.
_logger = logging.getLogger("edge.node_api")
_UNUSABLE_Q_LOG_EVERY_S = 60.0
_unusable_q_logged_at = float("-inf")

# Tên chữ (Odoo V2 / gateway Android gửi "ok") -> mã int của edge. Nghịch đảo của
# acm_rows.QUALITY (không import ở đây: module này không kéo store/config); có test ghim hai bên khớp.
QUALITY_NAMES = {"ok": 0, "stale": 1, "bad": 2, "sim": 8}
# Mã chất lượng thật chỉ là 0/1/2/8; ngoài int32 chắc chắn là rác (một int khổng lồ làm lỗi ghi
# history mỗi mục) nên bỏ mục đó thay vì đi tiếp.
Q_MIN, Q_MAX = -2 ** 31, 2 ** 31 - 1


def parse_quality(q) -> Optional[int]:
    """Mã chất lượng int của edge từ trường `q` của node, hoặc None nếu không dùng được.

    Giữ nguyên cách đọc cũ `int(q or 0)` (thiếu/null/rỗng -> 0, số, chuỗi số, bool) và thêm tên
    chữ ok|stale|bad|sim. Trước đây một `q` chữ làm int() ném ValueError -> HTTP 500 cho cả lô;
    giờ mục đó bị bỏ (người gọi tự log), các mục khác trong lô vẫn được nhận. Số ngoài int32 -> None."""
    try:
        code = int(q or 0)
    except (TypeError, ValueError, OverflowError):
        if isinstance(q, str):
            return QUALITY_NAMES.get(q.strip().lower())
        return None
    return code if Q_MIN <= code <= Q_MAX else None


def warn_unusable_quality(serial: str, count: int) -> None:
    """Một WARNING cho các mục bị bỏ vì `q` không dùng được; tối đa 1 dòng / 60 s cho cả tiến trình
    (node lỗi gửi mỗi giây không được làm ngập log; không khoá theo serial vì serial do client đặt)."""
    global _unusable_q_logged_at
    now = time.monotonic()
    if now - _unusable_q_logged_at >= _UNUSABLE_Q_LOG_EVERY_S:
        _unusable_q_logged_at = now
        _logger.warning("node %r: bỏ %d mục có q không hiểu được (chỉ nhận số int32 hoặc ok|stale|bad|sim); "
                        "log này tối đa 1 lần / %d giây", serial, count, int(_UNUSABLE_Q_LOG_EVERY_S))
