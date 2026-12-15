# -*- coding: utf-8 -*-
"""Giao diện chung cho mỗi driver nguồn (pcm.source kind = opcua/modbus_tcp/
modbus_rtu/serial/mqtt/sim). manager.py nạp đúng config._as_config() của Odoo
(xem pcm_source.py) và gọi Reading callback mỗi khi có giá trị mới.

on_reading(ch_code, v, s, q, ts, stable) — ts là epoch giây (float) hoặc None
(= 'bây giờ', giống quy ước _ts() trong ingest.py).
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

from ..quality import parse_quality

_logger = logging.getLogger("edge.drivers")

ReadingCb = Callable[[str, Optional[float], Optional[str], int, Optional[float], Optional[bool]], None]


@dataclass
class DriverStatus:
    status: str = "untested"          # untested | online | offline | error
    error: Optional[str] = None
    stats: dict = field(default_factory=dict)


class SourceDriver:
    """Lớp cơ sở — mỗi driver kế thừa và override các hàm cần thiết."""

    kind = "base"

    def __init__(self, source_cfg: dict, channels: list, on_reading: ReadingCb):
        self.cfg = source_cfg
        self.channels = channels or []          # channel._as_config() của từng kênh gắn vào nguồn này
        self.code = source_cfg.get("code") or ""
        self.on_reading = on_reading
        self._status = DriverStatus()
        self._bad_q_logged = False

    # -- vòng đời ----------------------------------------------------
    async def start(self) -> None:
        raise NotImplementedError

    async def stop(self) -> None:
        pass

    # -- quan sát ------------------------------------------------------
    def status(self) -> DriverStatus:
        return self._status

    def _mark_online(self):
        self._status.status, self._status.error = "online", None

    def _mark_error(self, err: str):
        self._status.status, self._status.error = "error", err[:200]

    def _emit(self, ch: str, v=None, s=None, q=0, ts=None, stable=None):
        code = parse_quality(q)
        if code is None:
            # `q` do thiết bị ngoài gửi (nguồn MQTT) và không dùng được: bỏ riêng số đọc này,
            # không để ngoại lệ phá callback. Log MỘT lần mỗi driver (thiết bị lỗi gửi liên tục).
            if not self._bad_q_logged:
                self._bad_q_logged = True
                _logger.warning("nguồn %s: bỏ số đọc kênh %r vì q không hiểu được (chỉ nhận số "
                                "int32 hoặc ok|stale|bad|sim); chỉ log lần đầu", self.code, ch)
            return
        self.on_reading(ch, v, s, code, ts if ts is not None else time.time(), stable)

    # -- điều khiển (Odoo -> edge -> thiết bị) -------------------------
    async def command(self, channel_code: str, cmd: str, value=None) -> dict:
        return {"ok": False, "error": "command không hỗ trợ trên nguồn '%s'" % self.kind}

    async def browse(self, node_id=None, path=None) -> dict:
        return {"ok": False, "error": "browse không hỗ trợ trên nguồn '%s'" % self.kind}

    async def test(self) -> dict:
        """Thử kết nối một lần, dùng cho pcm.source.action_test(). Mặc định:
        coi start() thành công là đủ (driver tự override nếu cần chi tiết hơn)."""
        t0 = time.time()
        try:
            await self.start()
            ok = self._status.status != "error"
            return {"ok": ok, "items": [{"name": self.code, "ok": ok,
                    "ms": int((time.time() - t0) * 1000), "detail": self._status.error or ""}]}
        except Exception as exc:                                  # noqa: BLE001
            return {"ok": False, "items": [{"name": self.code, "ok": False,
                    "ms": int((time.time() - t0) * 1000), "detail": str(exc)[:200]}],
                    "error": str(exc)[:200]}
        finally:
            await self.stop()
