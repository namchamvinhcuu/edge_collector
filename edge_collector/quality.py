# -*- coding: utf-8 -*-
"""Đọc trường chất lượng `q` do bên ngoài gửi (node HTTP, MQTT consumer, payload của nguồn MQTT).

Module nhỏ không phụ thuộc fastapi/paho/store để cả node_api, mqtt_consumer và drivers dùng chung.
"""
from typing import Optional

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
