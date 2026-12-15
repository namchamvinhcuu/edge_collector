# -*- coding: utf-8 -*-
"""Thực thi một lệnh xuống thiết bị/node - tách từ `inbound_api.api_command` (profile acm, bước 15a).

Hai bước, giữ NGUYÊN thứ tự của route cũ để `_log_request` vẫn nằm giữa kiểm tra và dispatch:
  * `parse_command(body)`: kiểm tra + chuẩn hoá body JSON object -> `Command` hoặc dict lỗi
    `{ok:false,status:error}` (thiếu serial/channel, giá trị không hữu hạn).
  * `execute_command(manager, command, drivers_only=False)`: driver -> `driver.command`; node đã biết ->
    `manager.queue_command`; TimeoutError -> `unknown` (PLC có thể đã chạy lệnh), lỗi khác -> `error`.
    `drivers_only=True` KHÔNG BAO GIỜ rơi xuống `queue_command` (đường `_down cmd` của hub: chỉ lệnh cho
    nguồn do edge tự chạy, không đẩy lệnh sang node ngoài).
Route `/api/command` vẫn lo đọc body, `_log_request` và dạng phản hồi; không đổi hành vi nào.
Dùng cùng logger `edge.inbound_api` như trước khi tách.
"""
import json
import logging
from dataclasses import dataclass
from typing import Optional

_logger = logging.getLogger("edge.inbound_api")


@dataclass
class Command:
    serial: str
    ch: str
    cmd: str
    value: object
    extra: dict
    request_id: Optional[str]


def parse_command(body: dict) -> tuple:
    """(Command, None) khi hợp lệ, (None, {ok:false,...}) khi không. `body` là JSON object."""
    serial, ch, cmd = body.get("serial"), body.get("channel"), body.get("cmd") or "read"
    value = body.get("value")
    if not serial or not ch:
        return None, {"ok": False, "status": "error", "error": "thiếu serial hoặc channel"}
    # request_id: uuid hex Odoo sinh cho mỗi lần bấm, node dùng để chống chạy
    # trùng. Chỉ nhận chuỗi ngắn - nó đi xuống firmware bộ đệm nhỏ.
    request_id = body.get("request_id")
    if not (isinstance(request_id, str) and 0 < len(request_id) <= 64):
        request_id = None
    # Tham số phụ cho các kiểu phát của đèn: {"ms": 10000} = sáng 10 giây rồi
    # tự tắt, {"cmd":"blink","period_ms":500,"ms":30000} = chớp 30 giây.
    #
    # Chỉ chuyển tiếp những khóa ĐÃ BIẾT, không bung nguyên body xuống node:
    # firmware phân tích gói này bằng một bộ đệm 192 byte, nên một body thừa
    # trường sẽ bị cắt mất và lệnh im lặng không chạy.
    # type() thay isinstance(): bool là subclass của int trong Python, {"ms": true}
    # từ Odoo sẽ lọt qua isinstance(x, (int, float)) và merge xuống firmware dưới
    # dạng JSON "true" - firmware đợi số nguyên cho "ms", hỏng lặng lẽ.
    extra = {k: body[k] for k in ("ms", "period_ms") if type(body.get(k)) in (int, float)}
    # request.json() nhận NaN/Infinity (và 1e400 -> inf); json.dumps lại phát ra
    # NaN/Infinity - không phải JSON hợp lệ, cJSON trên node bỏ cả gói, lệnh
    # mất im lặng không có ack. Chặn ở đây để Odoo nhận ok:false rõ ràng.
    # allow_nan=False bắt cả NaN lồng trong value dạng list/dict.
    for k, v in (*extra.items(), ("value", value)):
        try:
            json.dumps(v, allow_nan=False)
        except ValueError:
            return None, {"ok": False, "status": "error",
                          "error": "%s không phải số hữu hạn" % k}
    return Command(serial, ch, cmd, value, extra, request_id), None


async def execute_command(manager, command: Command, *, drivers_only: bool = False) -> dict:
    # `drivers_only` CHỈ theo tên: `execute_command(m, c, False)` nhầm sẽ lặng lẽ mở lại `queue_command`.
    serial, ch, cmd, value = command.serial, command.ch, command.cmd, command.value
    try:
        driver = manager.driver_for_channel(serial, ch)
        if driver:
            return await driver.command(ch, cmd, value)
        if not drivers_only and serial in manager.known_node_serials():
            # Node không bị gọi ngược được: hoặc đẩy xuống qua MQTT, hoặc xếp
            # hàng cho firmware cũ tự poll — manager tự chọn, xem queue_command().
            return await manager.queue_command(serial, ch, cmd, value, extra=command.extra,
                                               request_id=command.request_id)
    except TimeoutError:
        # Driver timeout SAU khi đã gửi frame ghi: PLC có thể đã chạy lệnh -
        # cùng nghĩa "unknown" như node không ACK (manager.queue_command).
        _logger.warning("timeout thực thi lệnh %s trên %s/%s", cmd, serial, ch)
        return {"ok": False, "status": "unknown",
                "error": "thiết bị không trả lời kịp - có thể đã thực thi"}
    except Exception as exc:                                        # noqa: BLE001
        _logger.exception("lỗi thực thi lệnh %s trên %s/%s", cmd, serial, ch)
        return {"ok": False, "status": "error", "error": str(exc)[:200]}
    return {"ok": False, "status": "error",
            "error": "không tìm thấy kênh %s của %s đang chạy trên edge này" % (ch, serial)}
