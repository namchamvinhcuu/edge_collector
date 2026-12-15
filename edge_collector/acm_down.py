# -*- coding: utf-8 -*-
"""Xử lý tin `_down` của hub Odoo V2 (profile acm, bước 15b).

Hợp đồng (Odoo `pcm_core`/`pcm_mqtt`): `{"type": ...}` với
  * `claim_decision {serial, status: approved|rejected, secret_sha256}`, `node_revoke {serial}`,
    `auto_approve {on}` -> cập nhật `AcmNodes` (chỉ áp `claim_decision` khi sha256 khớp bí mật của
    chính node, xem `AcmNodes.apply_decision`);
  * `config`, `ota` -> edge_collector không có chân thiết bị/firmware: log rồi bỏ;
  * `cmd {serial, channel, value}` -> GHI XUỐNG THIẾT BỊ THẬT. Tin này KHÔNG có id/ts/ack (D12), nên
    mọi lớp bảo vệ nằm ở edge, mặc định TẮT:
      1. công tắc nóng `EDGE_ACM_COMMANDS` (mặc định off), kiểm lại ngay trước khi ghi;
      2. node phải `approved` (không phải pending/revoked/rejected);
      3. kênh phải nằm trong `remote_write_channels[]` của một nguồn DRIVER (file nguồn cục bộ, D19);
         node đẩy (không có nguồn) bị từ chối; quyền chỉ có hiệu lực khi driver đang phục vụ kênh đó
         đúng là driver của nguồn khai báo quyền, và bị đóng trong lúc `apply_config` chạy;
      3b. giá trị chỉ là số hữu hạn / bool / chuỗi ngắn;
      4. `execute_command(..., drivers_only=True)`: không bao giờ rơi xuống `queue_command`
         (đẩy lệnh sang node ngoài);
      5. lệnh có CÙNG giá trị với lệnh gần nhất của CHÍNH kênh đó, trong `EDGE_ACM_CMD_SUPPRESS_S`, bị
         bỏ (QoS1 giao lại). Chỉ so với lệnh CUỐI của kênh: ON, OFF, ON liên tiếp vẫn chạy cả ba;
      6. lệnh chạy TUẦN TỰ (khóa FIFO), tối đa `CMD_MAX_PENDING` lệnh chờ, lệnh chờ quá
         `CMD_MAX_WAIT_S` bị bỏ vì quá hạn (phiên `clean_session` nhưng edge chậm vẫn không được ghi
         muộn); edge KHÔNG BAO GIỜ thử lại một lệnh ghi (thư viện driver, vd pymodbus, có thể tự gửi
         lại khung quá hạn: ngoài tầm của edge);
      7. mỗi lần thử có MỘT dòng INFO (serial, kênh, giá trị rút gọn, chấp nhận/từ chối + lý do) và
         một dòng kết quả; không bao giờ có khóa/bí mật.
Mọi tin được kiểm tra phòng thủ (JSON object, kiểu và độ dài chuỗi); tin hỏng bị bỏ và LOG.
"""
import asyncio
import json
import logging
import math
import time
from typing import Callable

from .acm_nodes import STATE_APPROVED
from .command_exec import execute_command, parse_command
from .config import settings

_logger = logging.getLogger("edge.acm.down")

CMD_MAX_PENDING = 16          # lệnh đang chạy + đang chờ: quá thì từ chối (không dồn hàng đợi vô hạn)
CMD_MAX_WAIT_S = 10.0         # chờ tới lượt lâu hơn: bỏ vì quá hạn
SUPPRESS_KEYS_MAX = 256       # trần số KÊNH có lệnh trong một cửa sổ chống trùng (cũng là trần tốc độ)
VALUE_STR_MAX = 64
ID_MAX = 128                  # serial/kênh Odoo dài hơn: từ chối (tên hợp lệ <= 64; chặn khoá bảng to)
_INT_MIN, _INT_MAX = -(2 ** 63), 2 ** 64 - 1
_LOG_VALUE_MAX = 40
_QUOTE_MAX = 64

_IGNORED_TYPES = frozenset(("config", "ota"))


def _quote(value) -> str:
    """Giá trị lấy từ mạng đưa vào log: repr + cắt, không cho xuống dòng/chuỗi điều khiển."""
    return repr(value[:_QUOTE_MAX] if isinstance(value, str) else type(value).__name__)


def _value_text(value) -> str:
    try:
        return json.dumps(value, ensure_ascii=True, allow_nan=False)[:_LOG_VALUE_MAX]
    except (TypeError, ValueError):
        return "?"


def _value_ok(value) -> bool:
    if isinstance(value, bool):
        return True
    if isinstance(value, int):
        return _INT_MIN <= value <= _INT_MAX
    if isinstance(value, float):
        return math.isfinite(value)
    return isinstance(value, str) and len(value) <= VALUE_STR_MAX


class AcmDown:
    def __init__(self, nodes, manager, config, *, clock: Callable[[], float] = time.monotonic):
        """`nodes`: AcmNodes · `manager`: SourceManager · `config`: AcmConfigWatcher (quyền ghi từ xa)."""
        self._nodes = nodes
        self._manager = manager
        self._config = config
        self._clock = clock
        self._lock = asyncio.Lock()           # lệnh chạy tuần tự, theo thứ tự tới
        self._tasks: set = set()
        self._recent: dict = {}               # (serial, kênh) -> (giá trị JSON, mốc nhận) của lệnh cuối
        self._closed = False

    def start(self) -> None:
        """Mở lại việc nhận lệnh (sau một `stop()`); AcmUplink.start() gọi."""
        self._closed = False

    # ------------------------------------------------------------------
    def handle(self, payload: bytes) -> None:
        """Gọi trên vòng asyncio với MỘT tin `_down` (đã qua trần kích thước của AcmHub)."""
        try:
            msg = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            _logger.warning("acm down: bỏ tin không phải JSON hợp lệ (%d byte)", len(payload))
            return
        if not isinstance(msg, dict):
            _logger.warning("acm down: bỏ tin không phải object JSON (%s)", type(msg).__name__)
            return
        kind = msg.get("type")
        if kind == "claim_decision":
            self._claim_decision(msg)
        elif kind == "node_revoke":
            self._node_revoke(msg)
        elif kind == "auto_approve":
            self._auto_approve(msg)
        elif kind == "cmd":
            self._cmd(msg)
        elif isinstance(kind, str) and kind in _IGNORED_TYPES:
            _logger.info("acm down: bỏ qua tin %s (edge_collector không có thiết bị pin/firmware)", kind)
        else:
            _logger.warning("acm down: bỏ tin loại lạ %s", _quote(kind))

    async def stop(self) -> None:
        """Dừng nhận lệnh mới và huỷ lệnh đang chạy/chờ (gọi TRƯỚC khi ngắt hub)."""
        self._closed = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # ------------------------------------------------------------------
    # quyết định node
    # ------------------------------------------------------------------
    def _claim_decision(self, msg: dict) -> None:
        serial, status = msg.get("serial"), msg.get("status")
        result = self._nodes.apply_decision(serial, status, msg.get("secret_sha256"))
        level = logging.INFO if result in ("applied", "unchanged") else logging.WARNING
        _logger.log(level, "acm down: claim_decision node=%s status=%s -> %s",
                    _quote(serial), _quote(status), result)

    def _node_revoke(self, msg: dict) -> None:
        serial = msg.get("serial")
        result = self._nodes.revoke(serial)
        level = logging.INFO if result in ("applied", "unchanged") else logging.WARNING
        _logger.log(level, "acm down: node_revoke node=%s -> %s", _quote(serial), result)

    def _auto_approve(self, msg: dict) -> None:
        on = msg.get("on")
        if not isinstance(on, bool):
            _logger.warning("acm down: auto_approve thiếu `on` kiểu bool - bỏ")
            return
        self._nodes.auto_approve = on
        _logger.info("acm down: auto_approve = %s (chỉ hiển thị; edge không tự duyệt node)", on)

    # ------------------------------------------------------------------
    # lệnh ghi
    # ------------------------------------------------------------------
    def _audit(self, serial, channel, value, outcome: str) -> None:
        _logger.info("acm cmd: serial=%s channel=%s value=%s -> %s",
                     _quote(serial), _quote(channel), _value_text(value), outcome)

    def _cmd(self, msg: dict) -> None:
        serial, channel, value = msg.get("serial"), msg.get("channel"), msg.get("value")
        if self._closed:
            return self._audit(serial, channel, value, "denied (edge đang dừng)")
        if not settings.acm_commands:
            return self._audit(serial, channel, value, "denied (EDGE_ACM_COMMANDS=off)")
        if not (isinstance(serial, str) and isinstance(channel, str) and serial and channel
                and len(serial) <= ID_MAX and len(channel) <= ID_MAX):
            return self._audit(serial, channel, value,
                               "denied (serial/channel phải là chuỗi không rỗng, <= %d ký tự)" % ID_MAX)
        if not _value_ok(value):
            return self._audit(serial, channel, value,
                               "denied (value phải là số hữu hạn, bool hoặc chuỗi <= %d ký tự)"
                               % VALUE_STR_MAX)
        if len(self._tasks) >= CMD_MAX_PENDING:
            return self._audit(serial, channel, value, "denied (hàng đợi lệnh đầy)")
        reason = self._duplicate(serial, channel, value)
        if reason:
            return self._audit(serial, channel, value, "suppressed (%s)" % reason)
        task = asyncio.get_running_loop().create_task(
            self._run_cmd(serial, channel, value, self._clock()))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _duplicate(self, serial: str, channel: str, value) -> str:
        """Lý do bỏ lệnh ("" = chạy). Bỏ khi lệnh CUỐI của kênh này (trong cửa sổ chống trùng) có cùng
        giá trị: QoS1 giao lại một lệnh ghi mà tin không có id để phân biệt (D12). Chỉ so với lệnh
        cuối nên ON, OFF, ON vẫn chạy đủ ba. Lần nhận được ghi nhận khi lệnh qua các cổng rẻ."""
        window = settings.acm_cmd_suppress_s
        if not (isinstance(window, (int, float)) and math.isfinite(window) and window > 0):
            return ""
        now = self._clock()
        recent = self._recent
        for key in [k for k, (_, at) in recent.items() if now - at >= window]:
            del recent[key]
        key = (serial, channel)
        value_key = json.dumps(value, sort_keys=True, allow_nan=False)
        last = recent.get(key)
        if last is not None and last[0] == value_key:
            return "trùng lệnh vừa nhận"
        if last is None and len(recent) >= SUPPRESS_KEYS_MAX:
            return "quá nhiều kênh nhận lệnh trong một cửa sổ (trần tốc độ)"
        recent[key] = (value_key, now)
        return ""

    async def _run_cmd(self, serial: str, channel: str, value, received: float) -> None:
        async with self._lock:
            if self._clock() - received > CMD_MAX_WAIT_S:
                return self._audit(serial, channel, value, "denied (quá hạn, chờ tới lượt quá %.0f s)"
                                   % CMD_MAX_WAIT_S)
            # Kiểm tra MỘT LẦN, ngay trước khi ghi, và KHÔNG có await giữa kiểm tra và tra driver bên
            # trong execute_command: cấu hình/trạng thái đã kiểm là cấu hình/trạng thái dùng để ghi.
            try:
                command, denied = self._authorize(serial, channel, value)
                if command is None:
                    return self._audit(serial, channel, value, "denied (%s)" % denied)
                self._audit(serial, channel, value, "accepted")
                result = await execute_command(self._manager, command, drivers_only=True)
            except asyncio.CancelledError:
                self._audit(serial, channel, value, "cancelled (edge dừng; kết quả ghi không rõ)")
                raise
            except Exception:                                        # noqa: BLE001
                _logger.exception("acm cmd: lỗi bất ngờ khi ghi serial=%s channel=%s",
                                  _quote(serial), _quote(channel))
                return
            if not isinstance(result, dict):
                result = {}
            _logger.info("acm cmd: serial=%s channel=%s result ok=%s status=%s",
                         _quote(serial), _quote(channel), result.get("ok"),
                         _quote(str(result.get("status", ""))[:20]))

    def _authorize(self, serial: str, channel: str, value) -> tuple:
        """(Command, None) được phép ghi, hoặc (None, lý do)."""
        if not settings.acm_commands:
            return None, "EDGE_ACM_COMMANDS=off"
        target = self._nodes.command_target(serial, channel)
        if target is None:
            return None, "node hoặc kênh không có trên edge này"
        edge_serial, edge_channel, state = target
        if state != STATE_APPROVED:
            return None, "node chưa được duyệt (trạng thái %s)" % state
        source = self._config.remote_write_source(edge_serial, edge_channel)
        if source is None:
            return None, ("kênh không nằm trong remote_write_channels của nguồn nào "
                          "(node đẩy cũng bị từ chối) hoặc đang nạp lại cấu hình")
        driver = self._manager.driver_for_channel(edge_serial, edge_channel)
        if driver is None or driver is not self._manager.get_driver(source):
            return None, "driver đang phục vụ kênh không phải driver của nguồn đã khai báo quyền ghi"
        command, error = parse_command({"serial": edge_serial, "channel": edge_channel,
                                        "cmd": "write", "value": value})
        if command is None:
            return None, "giá trị bị từ chối: %s" % _quote(str((error or {}).get("error", ""))[:60])
        return command, None
