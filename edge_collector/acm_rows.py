# -*- coding: utf-8 -*-
"""Hàng đo (`_rec`) của profile acm: dựng hàng, outbox bền, liveness node ảo.

Đường đi (design §5): driver -> EdgeAgent._on_value -> history (không đổi) ->
`AcmRows.add()` (RAM, mọi luồng) -> vòng flush 1 s `AcmRows.flush()` -> bảng
`acm_outbox` (bền, một dòng = một lô <= 4000 hàng / 400 KB = một tin `_rec`).
Việc GỬI lô (PUBACK, forced reconnect) là bước 12 - ở đây chỉ có phần không dùng mạng.

Hàng là dict `{"node","ch","v","ts","q","seq"}`. Odoo/hub âm thầm bỏ hàng sai (chỉ có
WARNING ở log Odoo, không phản hồi cho edge) nên MỌI quy tắc nằm ở đây và được ghim bằng
test thuộc tính: `q` chỉ ok|stale|sim|bad, `ts` đúng `YYYY-MM-DD HH:MM:SS` (UTC), `seq` int
trong 1..2^31-1, `node`/`ch` khớp `NAME_RE`.

Quy ước gọi: `add()` có thể chạy trên luồng paho; mọi thứ còn lại (flush, liveness) chỉ
chạy trên vòng asyncio của agent (một luồng).
"""
import collections
import json
import logging
import math
import re
import time
from datetime import datetime, timezone
from typing import Callable, Optional

from .acm_nodes import _utf8_ok
from .config import settings

_logger = logging.getLogger("edge.acm.rows")

# node/ch ở hub (`recRow.valid`): ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
SEQ_MAX = 2 ** 31 - 1
EPOCH_SANE_S = 1_600_000_000        # cùng giá trị mqtt_consumer.EPOCH_SANE_S (2020-09-13)
FUTURE_SKEW_S = 86400               # mốc xa hơn giờ nhận + 1 ngày: coi là sai, dùng giờ nhận
TEXT_MAX = 256                      # `v` dạng chữ dài hơn: bỏ hàng (không cắt: chữ cắt dở đánh lừa)
QUALITY = {0: "ok", 1: "stale", 2: "bad", 8: "sim"}     # mã cũ của edge -> chuỗi Odoo
GOOD_QUALITY = frozenset(("ok", "sim"))                 # hàng "tốt" làm node online
BATCH_MAX_ROWS = 4000               # hub nhận <= 5000 hàng / 512 KB một tin
BATCH_MAX_BYTES = 400_000
FLUSH_S = 1.0
FLUSH_MAX_READINGS = 20000          # mỗi nhịp lấy tối đa chừng này từ RAM (phần còn lại nhịp sau)
PENDING_MAX = 100_000               # RAM: quá thì bỏ giá trị MỚI (history vẫn giữ), có đếm
NODE_OFFLINE_S = 30.0               # design §4: offline sau N s không có hàng tốt
RETRY_MIN_S = 1.0
RETRY_MAX_S = 30.0
DROP_REASONS = ("unmapped", "value", "ts", "ram")


# ----------------------------------------------------------------------
# hàm thuần
# ----------------------------------------------------------------------
def quality_text(q) -> str:
    """0/None -> ok, 1 -> stale, 2 -> bad, 8 -> sim; mọi thứ khác (kể cả bool/chuỗi/float) -> bad."""
    if q is None:
        return "ok"
    if isinstance(q, int) and not isinstance(q, bool):
        return QUALITY.get(q, "bad")
    return "bad"


def ts_text(ts, fallback: float) -> Optional[str]:
    """Giây epoch -> `YYYY-MM-DD HH:MM:SS` UTC (không `T`/`Z`/ms: Odoo từ chối). None / số 0 /
    số < EPOCH_SANE_S (node chưa đồng bộ giờ, đường HTTP của node không lọc) / số > giờ nhận +
    FUTURE_SKEW_S (chỉ khi giờ nhận đáng tin) dùng `fallback` (giờ nhận, như đường MQTT) -
    thay thế IM LẶNG, không đếm. Không phải số (False, "", [], bool...) hoặc mốc vẫn vô lý
    (đồng hồ của CHÍNH edge sai) / không hữu hạn / ngoài khoảng năm -> None (bỏ hàng, có đếm)."""
    number = isinstance(ts, (int, float)) and not isinstance(ts, bool)
    # Chỉ None/số (0, quá cũ, quá xa tương lai) được thay bằng giờ nhận; False/""/[] là rác -> bỏ.
    # Mốc tương lai > FUTURE_SKEW_S: một hàng năm 2100 sẽ che MỌI hàng sau của kênh ở Odoo (lấy
    # theo ts mới nhất, Odoo không có chặn trên). Giờ nhận chỉ đủ tư cách làm "bây giờ" để so sánh khi
    # nó là số hữu hạn >= EPOCH_SANE_S: đồng hồ của CHÍNH edge sai (khởi động giờ 1970, chưa có
    # NTP) thì không được bắt ts đúng của node phải mang lỗi đó (và không bao giờ so sánh với
    # một giá trị không phải số).
    # Không gọi math.isfinite(fallback): ném OverflowError với int quá lớn; NaN đã rớt ở `>=`,
    # +inf vô hại (ts > inf là False; giờ nhận inf dùng để thay thế sẽ bị bỏ ở khối try dưới).
    clock_ok = (isinstance(fallback, (int, float)) and not isinstance(fallback, bool)
                and fallback >= EPOCH_SANE_S)
    if ts is None or (number and (ts < EPOCH_SANE_S
                                  or (clock_ok and ts > fallback + FUTURE_SKEW_S))):
        ts = fallback
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        return None
    try:
        if not math.isfinite(ts) or ts < EPOCH_SANE_S:
            return None
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    except (OverflowError, OSError, ValueError):
        return None


def value_of(v, s):
    """Số hữu hạn nếu có `v`, ngược lại chữ `s` (hub chỉ giữ `v`: chữ đi trong `v`).
    Trả (giá trị, None) hoặc (None, lý do) - `v` không hữu hạn là hàng hỏng, KHÔNG quay sang `s`."""
    if v is not None:
        if isinstance(v, bool):
            return float(v), None
        if isinstance(v, (int, float)):
            try:
                f = float(v)
            except OverflowError:
                return None, "value"
            return (f, None) if math.isfinite(f) else (None, "value")
        return None, "value"
    # NUL: psycopg2 từ chối chuỗi chứa \x00 -> Odoo mất đúng hàng đó (thiết bị serial hay đệm NUL).
    if isinstance(s, str) and s and len(s) <= TEXT_MAX and "\x00" not in s and _utf8_ok(s):
        return s, None
    return None, "value"


def make_row(acm_serial, acm_ch, v, s, q, ts, now: float):
    """(hàng chưa có seq, None) hoặc (None, lý do bỏ) với lý do thuộc DROP_REASONS."""
    if not (isinstance(acm_serial, str) and NAME_RE.match(acm_serial)
            and isinstance(acm_ch, str) and NAME_RE.match(acm_ch)):
        return None, "unmapped"
    value, why = value_of(v, s)
    if why:
        return None, why
    stamp = ts_text(ts, now)
    if stamp is None:
        return None, "ts"
    return {"node": acm_serial, "ch": acm_ch, "v": value, "ts": stamp, "q": quality_text(q)}, None


def seq_after(last: int, count: int) -> int:
    """Giá trị bộ đếm sau khi cấp `count` (>= 1) số liên tiếp: vòng 1..SEQ_MAX (không bao giờ 0)."""
    return ((last + count - 1) % SEQ_MAX) + 1


def seq_at(last: int, i: int) -> int:
    """Số thứ i (1-based) trong dãy cấp sau bộ đếm `last`."""
    return ((last + i - 1) % SEQ_MAX) + 1


def chunk_rows(rows: list, max_rows: int = BATCH_MAX_ROWS, max_bytes: int = BATCH_MAX_BYTES) -> list:
    """Chia hàng (đã có seq) thành các lô [(json_text, n_rows, bytes)], mỗi lô là MỘT tin `_rec`:
    <= max_rows hàng và <= max_bytes byte (trừ MỘT hàng đơn lẻ tự nó lớn hơn max_bytes: hàng không
    bao giờ bị cắt, thực tế < 600 B so với 400 000). JSON ASCII thuần (ensure_ascii) nên len == số byte."""
    # payload = "[" + ",".join(texts) + "]" = 1 + tổng(len + 1) bytes: cur_bytes bắt đầu từ 1.
    batches, cur, cur_bytes = [], [], 1
    for row in rows:
        text = json.dumps(row, separators=(",", ":"), allow_nan=False)
        size = len(text) + 1                     # + dấu phẩy (dấu ']' thay dấu phẩy cuối)
        if cur and (len(cur) >= max_rows or cur_bytes + size > max_bytes):
            batches.append(cur)
            cur, cur_bytes = [], 1
        cur.append(text)
        cur_bytes += size
    if cur:
        batches.append(cur)
    out = []
    for texts in batches:
        payload = "[" + ",".join(texts) + "]"
        out.append((payload, len(texts), len(payload)))
    return out


def drop_blocked(rows: list, blocked) -> tuple:
    """Lúc DRAIN: bỏ hàng của node đã bị thu hồi/từ chối (lô trong outbox không bao giờ bị viết lại).
    Trả (hàng còn lại, số hàng bỏ)."""
    if not blocked:
        return rows, 0
    kept = [r for r in rows if not (isinstance(r, dict) and r.get("node") in blocked)]
    return kept, len(rows) - len(kept)


# ----------------------------------------------------------------------
# liveness: online/offline của node ảo
# ----------------------------------------------------------------------
class NodeLiveness:
    """Node online khi có hàng TỐT, offline sau `offline_s` giây không có hàng tốt. Không lưu
    xuống đĩa (khởi động lại: node chưa có hàng tốt = chưa biết; bước 12 coi là offline khi
    republish). `drain_changes()` trả các chuyển trạng thái chưa được báo, mới nhất mỗi node."""

    def __init__(self, offline_s: float = NODE_OFFLINE_S,
                 clock: Callable[[], float] = time.monotonic):
        self._offline_s = offline_s
        self._clock = clock
        self._last: dict = {}        # acm_serial -> mốc hàng tốt gần nhất
        self._online: dict = {}      # acm_serial -> bool
        self._changes: dict = {}     # acm_serial -> bool (chưa báo)

    def note_good(self, acm_serial: str) -> None:
        self._last[acm_serial] = self._clock()
        if not self._online.get(acm_serial):
            self._online[acm_serial] = True
            self._changes[acm_serial] = True

    def tick(self) -> None:
        now = self._clock()
        for serial, last in self._last.items():
            if self._online.get(serial) and now - last >= self._offline_s:
                self._online[serial] = False
                self._changes[serial] = False

    def drain_changes(self) -> list:
        out = sorted(self._changes.items())
        self._changes = {}
        return out

    def snapshot(self) -> dict:
        return dict(self._online)

    def forget(self, acm_serial: str) -> None:
        self._last.pop(acm_serial, None)
        self._online.pop(acm_serial, None)
        self._changes.pop(acm_serial, None)


# ----------------------------------------------------------------------
# đường ống RAM -> acm_outbox
# ----------------------------------------------------------------------
class AcmRows:
    def __init__(self, store, nodes, clock: Callable[[], float] = time.time,
                 mono: Callable[[], float] = time.monotonic):
        self._store = store
        self._nodes = nodes
        self._clock = clock
        self._mono = mono
        self._pending: collections.deque = collections.deque()
        self.liveness = NodeLiveness(clock=mono)
        self.dropped = {k: 0 for k in DROP_REASONS}   # theo tiến trình (đếm xấp xỉ: nhiều luồng)
        self._drop_logged: set = set()                 # lý do bỏ hàng đã log (một lần mỗi lý do)
        self.error = ""                                # lý do flush đang kẹt ("" = ổn)
        self._fails = 0
        self._retry_at = 0.0

    # --- đường nóng (mọi luồng) ---------------------------------------
    def add(self, serial, ch, v, s, q, ts) -> None:
        if not self._nodes.known(serial, ch):
            return                       # node/kênh bị bỏ (sai tên, vượt trần): chỉ còn history
        if len(self._pending) >= PENDING_MAX:
            self.dropped["ram"] += 1
            return
        self._pending.append((serial, ch, v, s, q, ts, self._clock()))

    # --- vòng flush (luồng asyncio) ------------------------------------
    def _requeue(self, batch: list) -> None:
        self._pending.extendleft(reversed(batch))

    def _fail(self, why: str, batch: list) -> bool:
        self._requeue(batch)
        self._fails += 1
        delay = min(RETRY_MIN_S * (2 ** min(self._fails - 1, 10)), RETRY_MAX_S)
        self._retry_at = self._mono() + delay
        self.error = why
        return False

    def backlog(self) -> int:
        """Số hàng đo còn trong RAM chưa xuống outbox."""
        return len(self._pending)

    def flush(self, force: bool = False) -> bool:
        """Chuyển RAM -> acm_outbox. False = kẹt tạm thời (đọc lại sau, có lùi nhịp).
        `force=True` (chỉ lúc dừng): bỏ qua cổng lùi nhịp - cổng chống thử/log 1 Hz, không phải rào
        chắn lần ghi cuối."""
        self.liveness.tick()
        if not force and self._mono() < self._retry_at:
            return False
        batch = []
        for _ in range(min(len(self._pending), FLUSH_MAX_READINGS)):
            try:
                batch.append(self._pending.popleft())
            except IndexError:
                break
        if not batch:
            return True
        if self._nodes.load_error:
            # Bảng node hỏng (đã log + hiện trên /ops): hàng KHÔNG thể mang tên đúng. Bỏ và đếm,
            # history vẫn giữ - dồn RAM mãi chỉ để rồi bỏ.
            self.dropped["unmapped"] += len(batch)
            self.error = "node table unreadable"
            return True
        try:
            if not self._nodes.assign_serials():
                return self._fail("serial prefix not usable yet", batch)
            # Tên (serial Odoo, mã kênh, tiền tố) PHẢI nằm trên đĩa trước khi hàng dùng chúng
            # được ghi vào outbox: ánh xạ không bao giờ đổi sau khi đã đi ra khỏi tiến trình.
            if not self._nodes.flush():
                return self._fail("cannot store node names", batch)
            # Hàng bỏ khi dựng chỉ được cộng vào self.dropped SAU khi ghi outbox thành công: lô lỗi
            # được xếp lại và dựng lại ở nhịp sau, cộng ngay sẽ đếm lặp mỗi lần thử.
            rows, counts = [], {}
            discarded = {k: 0 for k in DROP_REASONS}
            for serial, ch, v, s, q, ts, arrived in batch:
                wire = self._nodes.wire(serial, ch)
                if wire is None:
                    discarded["unmapped"] += 1
                    continue
                row, why = make_row(wire[0], wire[1], v, s, q, ts, arrived)
                if row is None:
                    discarded[why or "value"] += 1
                    continue
                rows.append(row)
                counts[row["node"]] = counts.get(row["node"], 0) + 1
            if rows:
                bases = self._store.acm_seq_reserve(counts)
                seen = {}
                for row in rows:
                    seen[row["node"]] = k = seen.get(row["node"], 0) + 1
                    row["seq"] = seq_at(bases[row["node"]], k)
                cap = max(settings.acm_outbox_max_rows, 0)
                batches = chunk_rows(rows, max_rows=min(BATCH_MAX_ROWS, cap) if cap else BATCH_MAX_ROWS)
                self._store.acm_outbox_push(batches, max_rows=cap)
        except Exception:                                            # noqa: BLE001
            if self._fails == 0 or self.error != "cannot write acm outbox":
                _logger.exception("profile acm: không ghi được hàng đo vào outbox")
            return self._fail("cannot write acm outbox", batch)
        self._fails = 0
        self._retry_at = 0.0
        self.error = ""
        for why, n in discarded.items():
            if n:
                self.dropped[why] += n
                if why not in self._drop_logged:
                    # Odoo/hub cũng bỏ hàng sai trong im lặng: đây là dấu vết duy nhất ở phía edge.
                    self._drop_logged.add(why)
                    _logger.warning("profile acm: bỏ hàng đo (lý do %s, %d hàng đầu tiên) - "
                                    "đếm tiếp trên /ops", why, n)
        for row in rows:
            if row["q"] in GOOD_QUALITY:
                self.liveness.note_good(row["node"])
        return True

    # --- /ops ----------------------------------------------------------
    def view(self) -> dict:
        stats = self._store.acm_outbox_stats()
        stats.update(pending=len(self._pending), error=self.error,
                     discarded=dict(self.dropped))
        return stats
