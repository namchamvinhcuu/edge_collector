# -*- coding: utf-8 -*-
"""Đường gửi sự kiện SMT lên coasia_smt_ingest (profile EDGE_UPLINK_PROFILE=smt).

  enqueue_event() -> smt_outbox (SQLite, durable trước) -> _sender_loop gom
  batch <= 500 event / ~1 MB -> POST /smt/api/v1/events (1 request đang chạy
  tại một thời điểm) -> xóa event theo kết quả TỪNG event.

Hợp đồng (chốt 2026-10-26 với session coasia-odoo, vault
Features/SMT-Event-Uplink-Contract):
- results khớp theo event_id, KHÔNG theo vị trí. accepted/duplicate/rejected
  -> xóa (rejected: Odoo đã ghi dead-letter cùng transaction, có nút Retry
  bên Odoo). event không có trong results -> giữ, gửi lại.
- 400/413 cho cả batch -> chia đôi. Một event lẻ vẫn bị 400/413 -> cách ly
  cục bộ (smt_quarantine) chỉ khi TRONG CÙNG vòng có request khác được nhận
  (bằng chứng Odoo/proxy vẫn nhận envelope), hoặc khi 413 và riêng event đó
  vượt MAX_BATCH_BYTES. Ngoài ra coi là lỗi hệ thống: giữ nguyên, giãn nhịp,
  báo lỗi. Thiếu điều kiện này thì một lỗi 400/413 hàng loạt sẽ cách ly sạch
  outbox (không tự gửi lại được từ bảng cách ly).
- 401 clock_skew -> client đã chỉnh giờ theo server_time_ms, gửi lại ngay 1 lần.
- MỌI phản hồi khác 200 (kể cả lỗi mạng) -> giãn nhịp mũ 1->30s có jitter,
  Retry-After là sàn.
- Outbox đầy (EDGE_SMT_OUTBOX_LIMIT_MB): bỏ luồng B (metric.agg, counter) có
  đếm + log; luồng A (sự kiện nghiệp vụ) vẫn nhận.
"""
import asyncio
import datetime
import json
import logging
import math
import random
import time
import uuid
from typing import Optional

from .config import settings
from .smt_client import SmtClient
from .store import Store

_logger = logging.getLogger("edge.smt_uplink")

EVENTS_PATH = "/smt/api/v1/events"
CONFIG_PATH = "/smt/api/v1/config"
HEARTBEAT_PATH = "/smt/api/v1/heartbeat"

# Phiên bản giao thức gửi trong heartbeat (repo không có số phiên bản app).
PROTOCOL_VERSION = "smt-uplink-1"

TYPES_A = frozenset({"board.started", "board.completed", "station.state", "alarm.raised",
                     "alarm.cleared", "material.loaded", "material.unloaded"})
TYPES_B = frozenset({"counter", "metric.agg"})

MAX_BATCH_EVENTS = 500
# Odoo giới hạn 1 MB cho cả request - chừa phần vỏ envelope.
MAX_BATCH_BYTES = 1_000_000 - 4096
# Trần số request trong 1 vòng chia đôi: đủ cho ~2 event hỏng trong batch 500
# (mỗi event cần ~2*log2(500) = 18 request), chặn vòng chia đôi bắn hàng trăm
# request khi Odoo trả 400 cho MỌI thứ.
MAX_REQUESTS_PER_ROUND = 24
# Trần int32 của cột count bên Odoo (vượt -> 'count' is out of range).
METRIC_AGG_COUNT_MAX = 2 ** 31 - 1
BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 30.0
BACKOFF_JITTER = 0.2


def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _check_metric_agg(data: dict) -> None:
    """Luật avg của Odoo (D32, 2026-10-29): count > 0 bắt buộc có avg hữu hạn,
    count không âm, không vượt int32. Vi phạm thì Odoo đưa vào dead-letter và
    không bao giờ gửi lại - chặn sớm ở edge để mapper sai lộ ra ngay."""
    count = data.get("count")
    if count is None:
        return                            # phút rảnh: không có count -> không cần avg
    if not _is_number(count):
        raise ValueError("metric.agg: count phải là số, nhận %r" % (count,))
    if not math.isfinite(count) or count < 0 or count > METRIC_AGG_COUNT_MAX:
        raise ValueError("metric.agg: count ngoài khoảng 0..%d: %r" % (METRIC_AGG_COUNT_MAX, count))
    if count > 0:
        avg = data.get("avg")
        if not _is_number(avg) or not math.isfinite(avg):
            raise ValueError("metric.agg: count=%r > 0 nhưng avg thiếu hoặc không hữu hạn: %r"
                             % (count, avg))


def iso_utc_ms(epoch_s: float) -> str:
    dt = datetime.datetime.fromtimestamp(epoch_s, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ" % (dt.microsecond // 1000)


class SmtUplink:
    def __init__(self, store: Store, client: Optional[SmtClient] = None):
        self.store = store
        self.client = client or SmtClient()
        self._stopping = asyncio.Event()
        self._config_due = asyncio.Event()
        self._config_due.set()            # kéo config ngay lần đầu
        self._tasks: list = []
        self._backoff_until = 0.0         # time.monotonic()
        self._backoff_delay = BACKOFF_BASE_S
        self._full_warned = False
        self._config_error_logged: Optional[str] = None
        self.stats = {"batches": 0, "accepted": 0, "duplicate": 0, "rejected": 0,
                      "quarantined": 0, "dropped_b": int(store.kv_get("smt_dropped_b", 0) or 0),
                      "last_ok_ts": None, "last_error": None}

    # ------------------------------------------------------------------
    # Lối vào cho mapper sự kiện máy (CFX/SECS/OPC UA - chưa có).
    # ------------------------------------------------------------------
    def enqueue_event(self, type_: str, line: str, station: str, data: dict,
                      ts: Optional[float] = None) -> Optional[str]:
        """Ghi 1 sự kiện vào outbox, trả event_id; None khi bị bỏ vì outbox
        đầy (chỉ luồng B). ValueError khi type lạ hoặc data có số không hữu
        hạn (NaN/Infinity) hoặc metric.agg vi phạm luật count/avg - lỗi của
        mapper, không được nuốt."""
        if type_ not in TYPES_A and type_ not in TYPES_B:
            raise ValueError("loại sự kiện SMT không hợp lệ: %r" % type_)
        if type_ == "metric.agg":
            _check_metric_agg(data)
        limit = settings.smt_outbox_limit_mb * 1024 * 1024
        used = self.store.smt_outbox_stats()["bytes"]
        if used >= limit:
            if type_ in TYPES_B:
                self.stats["dropped_b"] += 1
                self.store.kv_set("smt_dropped_b", self.stats["dropped_b"])
                _logger.warning("outbox SMT đầy (%d/%d bytes): bỏ sự kiện %s %s/%s (tổng đã bỏ %d)",
                                used, limit, type_, line, station, self.stats["dropped_b"])
                return None
            _logger.error("outbox SMT đầy (%d/%d bytes) nhưng vẫn nhận sự kiện nghiệp vụ %s",
                          used, limit, type_)
        elif used >= limit * 0.8:
            if not self._full_warned:
                self._full_warned = True
                _logger.error("outbox SMT đã dùng %.0f%% giới hạn (%d/%d bytes)",
                              used * 100.0 / limit, used, limit)
        else:
            self._full_warned = False
        event_id = str(uuid.uuid4())
        event = {"event_id": event_id, "seq": self.store.smt_next_seq(), "type": type_,
                 "ts": iso_utc_ms(ts if ts is not None else self.client.now()),
                 "line": line, "station": station, "data": data}
        payload = json.dumps(event, allow_nan=False, separators=(",", ":"))
        self.store.smt_outbox_push(event_id, type_, payload)
        return event_id

    # ------------------------------------------------------------------
    async def start(self):
        self._tasks = [asyncio.create_task(self._sender_loop()),
                       asyncio.create_task(self._heartbeat_loop()),
                       asyncio.create_task(self._config_loop())]

    async def stop(self):
        self._stopping.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.client.aclose()

    def status(self) -> dict:
        st = self.store.smt_outbox_stats()
        return {**self.stats, "outbox_pending": st["pending"], "outbox_bytes": st["bytes"],
                "outbox_oldest_age_s": st["oldest_age_s"],
                "quarantine": self.store.smt_quarantine_count(),
                "config_rev": self.config_rev, "config_error": self.client.config_error()}

    @property
    def config_rev(self) -> Optional[str]:
        cfg = self.store.kv_get("smt_config")
        return cfg.get("config_rev") if isinstance(cfg, dict) else None

    # ------------------------------------------------------------------
    # Gửi
    # ------------------------------------------------------------------
    def _note_backoff(self, retry_after=None) -> None:
        """Mũ 1->30s có jitter; Retry-After (429) là sàn, không bị cắt bởi trần."""
        delay = self._backoff_delay * (1 + random.uniform(-BACKOFF_JITTER, BACKOFF_JITTER))
        if isinstance(retry_after, (int, float)) and not isinstance(retry_after, bool) \
                and retry_after > 0:
            delay = max(delay, float(retry_after))
        self._backoff_until = time.monotonic() + delay
        self._backoff_delay = min(self._backoff_delay * 2, BACKOFF_CAP_S)
        _logger.info("giãn nhịp gửi SMT: %.1fs (retry_after=%s)", delay, retry_after)

    def _clear_backoff(self) -> None:
        self._backoff_until = 0.0
        self._backoff_delay = BACKOFF_BASE_S

    def _check_config(self) -> bool:
        reason = self.client.config_error()
        if reason != self._config_error_logged:
            self._config_error_logged = reason
            if reason:
                _logger.error("không gửi được lên Odoo SMT: %s", reason)
                self.stats["last_error"] = reason
        return reason is None

    async def send_once(self) -> bool:
        """Một vòng gửi: True nếu có event rời outbox (gửi tiếp ngay)."""
        if time.monotonic() < self._backoff_until or not self._check_config():
            return False
        batch = self.store.smt_outbox_batch(MAX_BATCH_EVENTS, MAX_BATCH_BYTES)
        if not batch:
            return False
        rnd = {"requests": 0, "ok": False, "removed": 0, "leaves": []}
        await self._deliver(batch, rnd)
        kept = False
        for event_id, status, error, size in rnd["leaves"]:
            # 413 cho 1 event chỉ là bằng chứng event hỏng khi riêng nó vượt
            # giới hạn hợp đồng; nhỏ hơn mà vẫn 413 (proxy client_max_body_size,
            # giới hạn bên Odoo cấu hình sai) thì là lỗi hệ thống như 400.
            if rnd["ok"] or (status == 413 and size > MAX_BATCH_BYTES):
                if self.store.smt_quarantine_move(event_id, "http %s: %s" % (status, error)):
                    self.stats["quarantined"] += 1
                    rnd["removed"] += 1
                    _logger.error("cách ly sự kiện SMT %s (Odoo trả %s: %s)",
                                  event_id, status, error)
            else:
                self.stats["last_error"] = "Odoo trả %s cho sự kiện lẻ %s: %s" % (
                    status, event_id, error)
                _logger.error("Odoo trả %s cho sự kiện lẻ %s và không request nào trong vòng "
                              "được nhận - coi là lỗi hệ thống, giữ lại: %s",
                              status, event_id, error)
                kept = True
        if kept and time.monotonic() >= self._backoff_until:
            self._note_backoff()
        return rnd["removed"] > 0

    def _envelope(self, batch: list) -> bytes:
        head = json.dumps({"edge_code": settings.edge_code,
                           "sent_at": iso_utc_ms(self.client.now())},
                          separators=(",", ":"))
        return ("%s,\"events\":[%s]}" % (head[:-1], ",".join(e["payload"] for e in batch))
                ).encode("utf-8")

    async def _deliver(self, batch: list, rnd: dict, resynced: bool = False) -> bool:
        """Gửi batch; False = dừng cả vòng (đã đặt giãn nhịp)."""
        if rnd["requests"] >= MAX_REQUESTS_PER_ROUND:
            _logger.warning("vòng gửi SMT chạm trần %d request, dừng", MAX_REQUESTS_PER_ROUND)
            self._note_backoff()
            return False
        rnd["requests"] += 1
        res = await self.client.post(EVENTS_PATH, self._envelope(batch))
        status = res.get("status_code")
        if status == 200 and res.get("ok") and isinstance(res.get("results"), list):
            rnd["ok"] = True
            rnd["removed"] += self._apply_results(batch, res["results"])
            self.stats["batches"] += 1
            self.stats["last_ok_ts"] = time.time()
            self._clear_backoff()
            return True
        if status == 401 and res.get("error_code") == "clock_skew" and not resynced:
            _logger.warning("Odoo báo lệch giờ, đã chỉnh offset %.1fs, gửi lại",
                            self.client.clock_offset_s)
            return await self._deliver(batch, rnd, resynced=True)
        if status in (400, 413):
            if len(batch) == 1:
                rnd["leaves"].append((batch[0]["event_id"], status, res.get("error"),
                                      batch[0]["bytes"]))
                return True
            mid = len(batch) // 2
            _logger.info("Odoo trả %s cho batch %d sự kiện, chia đôi", status, len(batch))
            return (await self._deliver(batch[:mid], rnd)
                    and await self._deliver(batch[mid:], rnd))
        self.stats["last_error"] = "http %s: %s" % (status, res.get("error"))
        log = _logger.error if status in (200, 401, 403, 404) else _logger.info
        log("gửi sự kiện SMT thất bại (%s): %s %s", status, res.get("error_code") or "",
            res.get("error"))
        self._note_backoff(res.get("retry_after") if status == 429 else None)
        return False

    def _apply_results(self, batch: list, results: list) -> int:
        sent = {e["event_id"] for e in batch}
        done = []
        for r in results:
            if not isinstance(r, dict) or r.get("event_id") not in sent:
                continue
            status = r.get("status")
            if status in ("accepted", "duplicate", "rejected"):
                done.append(r["event_id"])
                self.stats[status] += 1
                if status == "rejected":
                    _logger.warning("Odoo từ chối sự kiện SMT %s (đã vào dead-letter): %s",
                                    r["event_id"], r.get("error"))
            else:
                _logger.warning("kết quả lạ cho sự kiện SMT %s: %r, giữ lại", r["event_id"], status)
        self.store.smt_outbox_delete(done)
        missing = len(sent) - len(set(done))
        if missing:
            _logger.info("%d sự kiện SMT không có kết quả từ Odoo, giữ lại gửi sau", missing)
        return len(done)

    async def _sender_loop(self):
        while not self._stopping.is_set():
            sent = False
            try:
                sent = await self.send_once()
            except Exception:                                        # noqa: BLE001
                _logger.exception("lỗi trong smt sender_loop")
                self._note_backoff()
            if not sent:
                await asyncio.sleep(1.0)

    # ------------------------------------------------------------------
    # heartbeat + config
    # ------------------------------------------------------------------
    async def heartbeat_once(self) -> dict:
        st = self.store.smt_outbox_stats()
        res = await self.client.post_json(HEARTBEAT_PATH, {
            "sent_at": iso_utc_ms(self.client.now()),
            "version": PROTOCOL_VERSION,
            "outbox_pending": st["pending"],
            "outbox_oldest_age_s": st["oldest_age_s"],
            "outbox_bytes": st["bytes"],
            "outbox_limit_bytes": settings.smt_outbox_limit_mb * 1024 * 1024,
            "dropped_b_count": self.stats["dropped_b"],
            "config_rev": self.config_rev,
        })
        if res.get("ok"):
            rev = res.get("config_rev")
            if isinstance(rev, str) and rev != self.config_rev:
                self._config_due.set()
        else:
            _logger.warning("heartbeat SMT thất bại (%s): %s", res.get("status_code"),
                            res.get("error"))
        return res

    async def pull_config_once(self) -> bool:
        res = await self.client.post_json(CONFIG_PATH, {})
        rev = res.get("config_rev")
        if not res.get("ok") or not isinstance(rev, str) or not isinstance(res.get("lines"), list):
            _logger.warning("kéo config SMT thất bại (%s): %s", res.get("status_code"),
                            res.get("error") or "phản hồi thiếu config_rev/lines")
            return False
        if rev != self.config_rev:
            # Lưu cả dict (kv_set json.dumps) - config_rev là CHUỖI, lưu thô thì
            # kv_get sẽ json.loads chuỗi trông như số thành float (Fix-History
            # 2026-10-02). Chưa áp vào driver: mapping trạm -> driver là bước sau.
            self.store.kv_set("smt_config", {k: res.get(k) for k in
                                             ("config_rev", "lines", "defect_types")})
            _logger.info("đã nhận config SMT config_rev=%s (%d line)", rev, len(res["lines"]))
        return True

    async def _heartbeat_loop(self):
        while not self._stopping.is_set():
            try:
                if self.client.config_error() is None:
                    await self.heartbeat_once()
            except Exception:                                        # noqa: BLE001
                _logger.exception("lỗi trong smt heartbeat_loop")
            await asyncio.sleep(settings.heartbeat_interval_s)

    async def _config_loop(self):
        while not self._stopping.is_set():
            try:
                await asyncio.wait_for(self._config_due.wait(), settings.config_poll_interval_s)
            except asyncio.TimeoutError:
                continue
            try:
                if self.client.config_error() is None and await self.pull_config_once():
                    self._config_due.clear()
            except Exception:                                        # noqa: BLE001
                _logger.exception("lỗi trong smt config_loop")
            if self._config_due.is_set():
                await asyncio.sleep(settings.config_poll_interval_s)
