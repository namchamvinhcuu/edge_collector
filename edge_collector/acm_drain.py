# -*- coding: utf-8 -*-
"""Xả `acm_outbox` lên hub (profile acm, bước 12b, plan D21).

Một vòng asyncio, MỘT lô `_rec` đang bay (<= 4000 hàng / 400 KB, ghép từ các lô cũ nhất còn lại):
  * Chỉ publish khi hub đã kết nối và KHÔNG có lô nào đang bay. Không `await` giữa `hub.publish()` và
    lúc ghi nhận mid (callback ack chạy trên cùng vòng asyncio nên không thể chen vào giữa).
  * Chỉ xoá các lô trong outbox khi nhận PUBACK của ĐÚNG mid của lô đó (các PUBACK của `_state`/
    `_birth`/`_claim` có mid khác nên không bao giờ xoá gì). Hub bị thay/dừng giữa chừng thì lô đang bay
    được coi là chưa gửi: hàng vẫn nằm trong outbox, gửi lại bản mới (Odoo khử trùng lặp theo
    node+kênh+ts+seq).
  * Không có PUBACK sau `ack_timeout(bytes)` = max(15, 5 + bytes/20000) giây: `hub.request_reconnect()`
    để CHÍNH luồng mạng của hub nối lại và paho gửi lại CHÍNH tin đang giữ - KHÔNG BAO GIỜ publish bản thứ
    hai. Các lần ép nối lại liên tiếp cách nhau 15 -> 30 -> 60 s; đồng hồ ack dừng khi mất kết nối và
    chạy lại từ đầu sau mỗi lần nối lại (`hub.epoch` đổi).
  * Hàng của node đã bị thu hồi/từ chối bị lọc LÚC XẢ (`drop_blocked`); lô lưu trữ không bao giờ bị viết
    lại, lô mà mọi hàng đều bị lọc thì xoá không gửi.
  * Cửa sổ phát lại (bước 16, plan D15, MẶC ĐỊNH TẮT = 0 s): PUBACK của hub không có nghĩa Odoo đã ghi
    (hub giữ hàng đợi trong RAM). Khi bật, các payload ĐÃ được PUBACK trong `window` giây gần nhất được
    giữ trong RAM (trần REPLAY_MAX_BYTES, không đụng SQLite) và gửi lại MỘT lần sau mỗi lần hub nối lại;
    Odoo khử trùng lặp theo node+kênh+ts+seq nhưng ghi một dòng ERROR "already exists" cho mỗi hàng trùng.
    Lô phát lại không xoá gì khỏi outbox và vẫn lọc node bị thu hồi lúc gửi.
Không chứa khoá/bí mật; log chỉ có số đếm và tên lớp lỗi.
"""
import asyncio
import collections
import json
import logging
import time
from typing import Any, Callable, Optional

from .acm_hub import SENT, topics
from .acm_rows import BATCH_MAX_BYTES, BATCH_MAX_ROWS, drop_blocked

_logger = logging.getLogger("edge.acm.drain")

TICK_S = 1.0
ACK_MIN_S = 15.0
ACK_BASE_S = 5.0
ACK_BYTES_PER_S = 20000.0
FORCE_FIRST_S = 15.0
FORCE_CAP_S = 60.0
RETRY_S = 5.0                 # đọc/xoá outbox lỗi: chờ chừng này rồi thử lại
REPLAY_MAX_BYTES = 2000000    # trần RAM của bộ đệm phát lại (payload JSON đã PUBACK)


def ack_timeout(nbytes: int) -> float:
    """Chờ PUBACK tối đa bao lâu cho một tin `nbytes` byte (đường uplink chậm vẫn kịp gửi 400 KB)."""
    return max(ACK_MIN_S, ACK_BASE_S + nbytes / ACK_BYTES_PER_S)


def force_delay(fails: int) -> float:
    """Khoảng cách tối thiểu giữa hai lần ép nối lại liên tiếp: 15, 30, 60, 60 ... giây."""
    return min(FORCE_CAP_S, FORCE_FIRST_S * (2.0 ** max(fails - 1, 0)))


class _Flight:
    """Lô `_rec` đang chờ PUBACK."""
    __slots__ = ("hub", "mid", "ids", "rows", "filtered", "size", "timeout", "epoch", "deadline",
                 "acked", "started", "payload", "replay")

    def __init__(self, hub, mid, ids, rows, filtered, size, now, payload=None, replay=False):
        self.hub, self.mid, self.ids = hub, mid, ids
        self.rows, self.filtered, self.size = rows, filtered, size
        self.payload, self.replay = payload, replay
        self.timeout = ack_timeout(size)
        self.epoch = hub.epoch
        self.started = now
        self.deadline = now + self.timeout
        self.acked = False


class AcmDrain:
    def __init__(self, store, nodes, hub_fn: Callable[[], Any],
                 clock: Callable[[], float] = time.monotonic,
                 replay_window_fn: Optional[Callable[[], Any]] = None):
        """`hub_fn()` -> AcmHub hiện tại của HubLink (hoặc None). `replay_window_fn()` -> số giây của
        cửa sổ phát lại, đọc MỖI lần dùng (nóng); None/0/không phải số dương = tắt."""
        self.store = store
        self.nodes = nodes
        self._hub_fn = hub_fn
        self._clock = clock
        self._window_fn = replay_window_fn
        self._recent: "collections.deque" = collections.deque()   # (thời điểm PUBACK, payload bytes)
        self._recent_bytes = 0
        self._replay: list = []                 # payload còn chờ phát lại sau lần nối lại gần nhất
        self._seen_hub: Any = None
        self._seen_epoch: Any = None
        self.replayed_rows = 0
        self.replayed_batches = 0
        self._wake = asyncio.Event()
        self._flight: Optional[_Flight] = None
        self._retry_after = 0.0
        self._force_fails = 0
        self._next_force_at = 0.0
        self.sent_rows = 0
        self.sent_batches = 0
        self.filtered_rows = 0
        self.unsendable_rows = 0
        self.forced = 0
        self.error = ""
        self._exc_logged: set = set()

    # ------------------------------------------------------------------
    def acked(self, mid: int) -> None:
        """PUBACK của hub hiện tại (HubLink đã lọc hub cũ). Chạy trên vòng asyncio."""
        flight = self._flight
        if flight is not None and flight.mid == mid:
            flight.acked = True
            self._wake.set()

    def kick(self) -> None:
        self._wake.set()

    def view(self) -> dict:
        flight = self._flight
        return {"inflight_rows": flight.rows if flight is not None else 0,
                "inflight_age_s": round(max(self._clock() - flight.started, 0.0), 1)
                if flight is not None else 0.0,
                "sent_rows": self.sent_rows, "sent_batches": self.sent_batches,
                "filtered_rows": self.filtered_rows, "unsendable_rows": self.unsendable_rows,
                "forced_reconnects": self.forced,
                "replayed_rows": self.replayed_rows, "replayed_batches": self.replayed_batches,
                "replay_buffer_bytes": self._recent_bytes,
                "error": self.error}

    # ------------------------------------------------------------------
    async def run(self, stopping: asyncio.Event) -> None:
        while not stopping.is_set():
            self._wake.clear()                  # trước step(): một kick trong lúc chạy không bị mất
            try:
                await self.step()
            except asyncio.CancelledError:
                raise
            except Exception as exc:                                 # noqa: BLE001
                self._fail("internal", exc)
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=TICK_S)
            except asyncio.TimeoutError:
                pass

    def _fail(self, what: str, exc: BaseException) -> None:
        name = type(exc).__name__
        self.error = "%s: %s" % (what, name)
        self._retry_after = self._clock() + RETRY_S
        if (what, name) not in self._exc_logged:        # traceback MỘT lần cho mỗi (việc, loại lỗi)
            self._exc_logged.add((what, name))
            _logger.error("profile acm: xả outbox lỗi (%s)", what, exc_info=exc)

    def _window(self) -> float:
        """Cửa sổ phát lại (giây), đọc nóng; 0 = tắt (mặc định)."""
        value = self._window_fn() if self._window_fn is not None else 0
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return 0.0
        return float(value) if value > 0 else 0.0

    def _forget(self) -> None:
        self._recent.clear()
        self._recent_bytes = 0
        self._replay = []

    def _prune(self, now: float, window: float) -> None:
        while self._recent and (now - self._recent[0][0] > window or self._recent_bytes > REPLAY_MAX_BYTES):
            self._recent_bytes -= len(self._recent.popleft()[1])

    def _remember(self, payload: Optional[bytes]) -> None:
        """Ghi payload vừa được PUBACK vào bộ đệm phát lại (chỉ khi cửa sổ bật)."""
        window = self._window()
        if window <= 0:
            self._forget()
            return
        if payload is None or len(payload) > REPLAY_MAX_BYTES:
            return
        now = self._clock()
        self._recent.append((now, payload))
        self._recent_bytes += len(payload)
        self._prune(now, window)

    def _track_connection(self, hub) -> None:
        """Hub vừa (nối lại) kết nối -> lập danh sách payload cần phát lại trong cửa sổ."""
        if self._recent and self._window() <= 0:
            self._forget()                      # tắt nóng lúc rảnh: trả RAM ngay, không đợi lần ack sau
        if hub is None or not hub.connected:
            return
        if hub is self._seen_hub and hub.epoch == self._seen_epoch:
            return
        self._seen_hub, self._seen_epoch = hub, hub.epoch
        window = self._window()
        if window <= 0:
            self._forget()
            return
        self._prune(self._clock(), window)
        self._replay = [payload for _, payload in self._recent]

    def _send_replay(self, hub) -> None:
        """Gửi MỘT payload phát lại (cùng cơ chế một lô đang bay; không xoá gì khỏi outbox)."""
        if self._window() <= 0:                 # tắt nóng giữa chừng: bỏ phần còn lại
            self._forget()
            return
        original = self._replay[0]              # chỉ bỏ khỏi danh sách khi đã gửi/lọc hết: lỗi -> nhịp sau thử lại
        rows, filtered = drop_blocked(json.loads(original), self.nodes.blocked_serials())
        if not rows:
            self._replay.pop(0)
            self._wake.set()                    # mọi hàng thuộc node bị thu hồi: sang payload kế tiếp
            return
        payload = original if not filtered else json.dumps(rows, separators=(",", ":"),
                                                           allow_nan=False).encode("utf-8")
        # KHÔNG await từ đây tới khi ghi nhận mid.
        status, mid = hub.publish(topics(hub.code)["rec"], payload, kind="rec")
        if status != SENT:
            return                              # giữ nguyên ở đầu danh sách, nhịp sau thử lại
        self._replay.pop(0)
        self._flight = _Flight(hub, mid, [], len(rows), 0, len(payload), self._clock(), replay=True)

    async def step(self) -> None:
        hub = self._hub_fn()
        flight = self._flight
        if flight is not None and flight.hub is not hub:
            # Hub đã bị thay/dừng: client mới có hàng đợi paho RỖNG nên tin cũ không còn được gửi lại.
            # Hàng vẫn nằm trong outbox (chưa xoá) -> gửi lại bằng một tin mới.
            self._flight = flight = None
        if flight is not None:
            if not flight.acked:
                self._watch(hub, flight)
                return
            if self._clock() < self._retry_after:
                return
            if flight.ids and not await self._delete(flight.ids):
                return
            if flight.replay:
                self.replayed_rows += flight.rows
                self.replayed_batches += 1
            else:
                self.sent_rows += flight.rows
                self.sent_batches += 1
                self.filtered_rows += flight.filtered
                self._remember(flight.payload)
            self._force_fails = 0
            self._next_force_at = 0.0
            self.error = ""
            self._flight = None
        # SAU khi ghi nhận lô vừa PUBACK (`_remember`) để lần nối lại này cũng phát lại lô đó.
        self._track_connection(hub)
        if hub is None or not hub.connected or self._clock() < self._retry_after:
            return
        if self._replay:
            self._send_replay(hub)              # trước các lô mới: phát lại xong mới xả tiếp
            return
        await self._send_next()

    # ------------------------------------------------------------------
    def _watch(self, hub, flight: _Flight) -> None:
        if not hub.connected:
            return                              # đồng hồ ack dừng: hub tự nối lại, paho gửi lại tin này
        now = self._clock()
        epoch = hub.epoch
        if epoch != flight.epoch:
            # Vừa nối lại: paho gửi lại tin sau on_connect -> đồng hồ ack chạy lại từ đầu.
            flight.epoch = epoch
            flight.deadline = max(now + flight.timeout, self._next_force_at)
            return
        if now < flight.deadline:
            return
        self._force_fails += 1
        self.forced += 1
        delay = force_delay(self._force_fails)
        self._next_force_at = now + delay
        flight.deadline = now + max(flight.timeout, delay)
        self.error = "no PUBACK, reconnecting"
        _logger.warning("profile acm: hub không PUBACK lô %d hàng sau %.0f s - nối lại (lần %d)",
                        flight.rows, now - flight.started, self._force_fails)
        hub.request_reconnect()                 # luồng mạng của hub tự nối lại; KHÔNG publish lại

    async def _delete(self, ids: list) -> bool:
        try:
            await asyncio.to_thread(self.store.acm_outbox_delete, ids)
        except Exception as exc:                                     # noqa: BLE001
            self._fail("delete", exc)
            return False
        return True

    async def _drop_unencodable(self, batches: list, exc: BaseException) -> None:
        bad = []
        for batch in batches:
            try:
                json.dumps(batch["rows"], separators=(",", ":"), allow_nan=False)
            except (TypeError, ValueError):
                bad.append(batch)
        self._fail("encode", exc)
        if not bad:                             # mỗi lô đều mã hoá được riêng lẻ: lỗi không lường trước
            return
        _logger.error("profile acm: bỏ %d lô không serialize được khỏi outbox", len(bad))
        if await self._delete([b["id"] for b in bad]):
            self.unsendable_rows += sum(b["n_rows"] for b in bad)
            self._wake.set()

    async def _send_next(self) -> None:
        try:
            batches = await asyncio.to_thread(self.store.acm_outbox_oldest, BATCH_MAX_ROWS,
                                              BATCH_MAX_BYTES)
        except Exception as exc:                                     # noqa: BLE001
            self._fail("read", exc)
            return
        if self.error.startswith("read:"):
            self.error = ""                     # đọc lại được: đừng để /ops giữ lỗi cũ khi outbox rỗng
        if not batches:
            return
        ids = [b["id"] for b in batches]
        rows = [row for b in batches for row in b["rows"]]
        rows, filtered = drop_blocked(rows, self.nodes.blocked_serials())
        if not rows:
            # Mọi hàng thuộc node bị thu hồi/từ chối: không có gì để gửi, xoá lô.
            if await self._delete(ids):
                self.filtered_rows += filtered
                self._wake.set()
            return
        try:
            payload = json.dumps(rows, separators=(",", ":"), allow_nan=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            # Có lô không serialize được (đĩa/sửa tay: NaN, kiểu lạ): chỉ bỏ ĐÚNG lô hỏng, không để nó
            # chặn hàng đợi và không kéo các lô tốt đi cùng.
            await self._drop_unencodable(batches, exc)
            return
        hub = self._hub_fn()                    # có thể đã đổi/ngắt trong lúc đọc SQLite
        if hub is None or not hub.connected:
            return
        # KHÔNG await từ đây tới khi ghi nhận mid.
        status, mid = hub.publish(topics(hub.code)["rec"], payload, kind="rec")
        if status != SENT:
            return                              # offline/full/busy/error: nhịp sau thử lại
        self._flight = _Flight(hub, mid, ids, len(rows), filtered, len(payload), self._clock(),
                               payload=payload)
