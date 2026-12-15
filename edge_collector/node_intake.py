# -*- coding: utf-8 -*-
"""Lõi nhận số đo từ node, KHÔNG phụ thuộc FastAPI/HTTP.

`node_api.node_measurements` (HTTP) và host không-HTTP (vd app Android chạy EdgeAgent trong cùng
tiến trình, Kotlin đưa từng lô sang Python) dùng chung đúng một vòng lặp này, nên hai đường không
thể lệch nhau. Chỉ dùng thư viện chuẩn và `.quality` (kiểm tra bằng
tests/test_agent_path_has_no_fastapi.py).

Hàm là ĐỒNG BỘ và PHẢI chạy trên event loop của agent: chuỗi `EdgeAgent.push_node_reading` ->
`_on_value` ghi history và các dict dùng chung, chưa được chứng minh an toàn đa luồng. Từ luồng khác
(vd Kotlin/Go qua Chaquopy) bọc trong một `async def` nhỏ rồi `asyncio.run_coroutine_threadsafe(...,
loop)`; KHÔNG dùng `loop.call_soon_threadsafe`: nó bỏ mất kết quả {"accepted","skipped"} và ngoại lệ
chỉ rơi vào exception handler của loop.

Đầu vào PHẢI là list/tuple Python thật chứa dict Python thật. Kiểu khác (proxy `java.util.List`/`Map`
của Chaquopy, generator, set, deque...) cho kết quả 0/0 trông y như lô rỗng và mục không phải dict bị
bỏ không đếm: phía host hãy đưa JSON đã `json.loads` hoặc `[dict(m) for m in ...]`. Lỗi kiểu này
để lại MỘT dòng WARNING (tối đa 1 dòng / 60 s cho cả tiến trình, chỉ ghi TÊN kiểu và số lượng,
không ghi giá trị) để lỗi phía host không làm mất dữ liệu mà không có dấu vết.
"""
import logging
import time

from .quality import parse_quality, warn_unusable_quality

_logger = logging.getLogger("edge.node_intake")
MAX_ITEMS = 1000        # chỉ đọc chừng này mục đầu của một lô (như /node/v1/measurements trước đây)
_WRONG_TYPE_LOG_EVERY_S = 60.0
_wrong_type_logged_at = float("-inf")


def _warn_wrong_type(serial, what: str) -> None:
    """Một WARNING cho đầu vào sai kiểu, tối đa 1 dòng / 60 s cho cả tiến trình (host lỗi gọi mỗi
    giây không được làm ngập log). `what` chỉ chứa tên kiểu/số lượng; serial ghi bằng %r (client đặt)."""
    global _wrong_type_logged_at
    now = time.monotonic()
    if now - _wrong_type_logged_at >= _WRONG_TYPE_LOG_EVERY_S:
        _wrong_type_logged_at = now
        _logger.warning("node %r: lô số đo bị bỏ một phần hoặc toàn bộ vì sai kiểu: %s (cần list/tuple "
                        "Python thật chứa dict Python thật); log này tối đa 1 lần / %d giây",
                        serial, what, int(_WRONG_TYPE_LOG_EVERY_S))


def ingest_measurements(agent, serial, items) -> dict:
    """Đẩy các số đo của node `serial` vào `agent.push_node_reading`.

    `items` là list/tuple các dict {ch, v, s, q, ts (mili giây), stable}. Trả
    {"accepted": n, "skipped": k}:
      - accepted: mục đã được agent nhận;
      - skipped:  mục bị bỏ vì `q` không dùng được (xem quality.parse_quality) hoặc vì agent từ chối
                  (push_node_reading trả đúng `False`: profile acm, serial thuộc nguồn driver).
    Mục không phải dict hoặc thiếu `ch` bị bỏ qua và KHÔNG được đếm ở đâu (đúng như trước); mục không
    phải dict (và `items` sai kiểu) còn để lại một WARNING có giới hạn tần suất.
    `items` không phải list/tuple -> {"accepted": 0, "skipped": 0}. Ngoại lệ của agent không bị nuốt."""
    if not isinstance(items, (list, tuple)):
        _warn_wrong_type(serial, "items là %s" % type(items).__name__)
        return {"accepted": 0, "skipped": 0}
    accepted = unusable = refused = not_dict = 0
    first_bad_type = ""
    for it in items[:MAX_ITEMS]:
        if not isinstance(it, dict):
            not_dict += 1
            if not first_bad_type:
                first_bad_type = type(it).__name__
            continue
        ch = it.get("ch")
        if not ch:
            continue
        q = parse_quality(it.get("q"))
        if q is None:
            unusable += 1
            continue
        ts = it.get("ts")
        if agent.push_node_reading(
            serial, ch, it.get("v"), it.get("s"), q,
            (ts / 1000.0) if isinstance(ts, (int, float)) else None,
            it.get("stable"),
        ) is False:
            refused += 1
            continue
        accepted += 1
    if unusable:
        warn_unusable_quality(serial, unusable)
    if not_dict:
        _warn_wrong_type(serial, "%d mục không phải dict (đầu tiên là %s)" % (not_dict, first_bad_type))
    return {"accepted": accepted, "skipped": unusable + refused}
