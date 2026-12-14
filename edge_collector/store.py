# -*- coding: utf-8 -*-
"""SQLite cục bộ của edge — lịch sử đo (Odoo chỉ giữ snapshot last_*, xem
pcm_channel.py) + hàng đợi gửi offline (outbox) khi mất mạng tới Main.

Một kết nối dùng chung, khóa bằng threading.Lock: lưu lượng của một edge (vài
chục kênh, vài giây/mẫu) không đáng để đổi sang connection-pool/async driver.
"""
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Iterable, Optional

_SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS seq_counter (
    serial TEXT PRIMARY KEY,
    seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    serial TEXT NOT NULL,
    bid TEXT NOT NULL,
    seq INTEGER NOT NULL,
    payload TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_outbox_serial ON outbox(serial, id);
CREATE TABLE IF NOT EXISTS history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    serial TEXT NOT NULL,
    ch TEXT NOT NULL,
    ts REAL NOT NULL,
    v REAL,
    s TEXT,
    q INTEGER NOT NULL DEFAULT 0,
    stable INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_history_lookup ON history(serial, ch, ts);
CREATE INDEX IF NOT EXISTS ix_history_ts ON history(ts);
CREATE TABLE IF NOT EXISTS smt_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS smt_quarantine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS acm_nodes (
    serial TEXT PRIMARY KEY,
    acm_serial TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT 'pending',
    answer TEXT NOT NULL DEFAULT '',
    answer_ts REAL NOT NULL DEFAULT 0,
    first_seen REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_acm_nodes_acm_serial
    ON acm_nodes(acm_serial) WHERE acm_serial <> '';
CREATE TABLE IF NOT EXISTS acm_chmap (
    serial TEXT NOT NULL,
    edge_ch TEXT NOT NULL,
    acm_ch TEXT NOT NULL,
    PRIMARY KEY (serial, edge_ch),
    UNIQUE (serial, acm_ch)
);
CREATE TABLE IF NOT EXISTS acm_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payload TEXT NOT NULL,
    n_rows INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    created_at REAL NOT NULL
);
"""

# seq_counter dùng chung với measurements - khóa riêng cho sự kiện SMT (một
# bộ đếm cho cả edge, không theo serial).
_SMT_SEQ_KEY = "smt:events"

# Số dòng outbox bị bỏ vì vượt EDGE_OUTBOX_MAX_ROWS (cộng dồn, bền qua restart).
_OUTBOX_DROPPED_KEY = "outbox_dropped"
# Mỗi lần push bỏ tối đa chừng này dòng cũ nhất: giữ _lock ngắn khi người vận
# hành hạ trần xuống thấp trên một backlog lớn (các push sau tiếp tục bỏ cho
# tới khi hội tụ về trần).
OUTBOX_DROP_CHUNK = 5000

# Outbox acm: số HÀNG ĐO (readings, không phải lô) đã bỏ vì trần EDGE_ACM_OUTBOX_MAX_ROWS.
_ACM_DROPPED_KEY = "acm_outbox_dropped"
# Bộ đếm seq theo node Odoo dùng chung bảng seq_counter, khoá "acm:<serial Odoo>".
_ACM_SEQ_PREFIX = "acm:"
ACM_SEQ_MAX = 2 ** 31 - 1      # cột seq của Odoo là int4


class Store:
    def __init__(self, path: Path):
        self._lock = threading.Lock()
        self._cx = sqlite3.connect(str(path), check_same_thread=False)
        self._cx.executescript(_SCHEMA)
        self._cx.commit()
        # Đếm smt_outbox giữ trong RAM, quét bảng 1 lần lúc mở: COUNT/SUM cả
        # bảng mỗi lần hỏi tốn ~0,5s ở 2 triệu dòng và chặn event loop.
        self._smt_count, self._smt_bytes = self._cx.execute(
            "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM smt_outbox").fetchone()
        # Tương tự cho outbox đo lường: đếm trong RAM (outbox_count() được gọi
        # từ heartbeat/healthz/ops) + số dòng đã BỎ vì vượt EDGE_OUTBOX_MAX_ROWS
        # (lưu bền trong kv, đọc 1 lần ở đây; ghi bằng SQL thô dưới _lock).
        self._outbox_count = self._cx.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
        row = self._cx.execute(
            "SELECT value FROM kv WHERE key=?", (_OUTBOX_DROPPED_KEY,)).fetchone()
        try:
            self._outbox_dropped = max(int(json.loads(row[0])), 0) if row else 0
        except (TypeError, ValueError, OverflowError):   # kv hỏng tay: Infinity/1e400
            self._outbox_dropped = 0
        # Outbox acm: đếm lô / hàng đo / byte trong RAM (quét 1 lần lúc mở) + số hàng đã bỏ.
        self._acm_batches, self._acm_rows, self._acm_bytes = self._cx.execute(
            "SELECT COUNT(*), COALESCE(SUM(n_rows), 0), COALESCE(SUM(bytes), 0) "
            "FROM acm_outbox").fetchone()
        row = self._cx.execute(
            "SELECT value FROM kv WHERE key=?", (_ACM_DROPPED_KEY,)).fetchone()
        try:
            self._acm_dropped = max(int(json.loads(row[0])), 0) if row else 0
        except (TypeError, ValueError, OverflowError):
            self._acm_dropped = 0

    # ------------------------------------------------------------------
    # kv — api_key, config_rev đã áp dụng, boot_id, config cache...
    # ------------------------------------------------------------------
    def kv_get(self, key: str, default=None):
        with self._lock:
            row = self._cx.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        if not row:
            return default
        try:
            return json.loads(row[0])
        except ValueError:
            return row[0]

    def kv_set(self, key: str, value) -> None:
        raw = value if isinstance(value, str) else json.dumps(value)
        with self._lock:
            self._cx.execute(
                "INSERT INTO kv(key, value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, raw),
            )
            self._cx.commit()

    # ------------------------------------------------------------------
    # seq — mỗi serial một bộ đếm riêng, dùng làm (bid, seq) chống trùng
    # ở Odoo (pcm.device._seen_batch, PCM-04).
    # ------------------------------------------------------------------
    def next_seq(self, serial: str) -> int:
        with self._lock:
            cur = self._cx.execute(
                "INSERT INTO seq_counter(serial, seq) VALUES(?, 1) "
                "ON CONFLICT(serial) DO UPDATE SET seq = seq_counter.seq + 1 "
                "RETURNING seq",
                (serial,),
            )
            seq = cur.fetchone()[0]
            self._cx.commit()
        return seq

    # ------------------------------------------------------------------
    # outbox — durable trước khi thử gửi, xoá sau khi Main ACK.
    # ------------------------------------------------------------------
    def outbox_push(self, serial: str, bid: str, seq: int, payload: dict,
                    max_rows: int = 0) -> int:
        """max_rows > 0: giữ outbox <= max_rows bằng cách bỏ dòng CŨ NHẤT (toàn
        cục, theo id) trong CÙNG transaction với INSERT; 0 = không giới hạn
        (mặc định, hành vi cũ). Dòng vừa chèn không bao giờ bị bỏ."""
        with self._lock:
            try:
                cur = self._cx.execute(
                    "INSERT INTO outbox(serial, bid, seq, payload, created_at) VALUES(?,?,?,?,?)",
                    (serial, bid, seq, json.dumps(payload), time.time()),
                )
                row_id = cur.lastrowid
                dropped = 0
                excess = self._outbox_count + 1 - max_rows if max_rows > 0 else 0
                if excess > 0:
                    d = self._cx.execute(
                        "DELETE FROM outbox WHERE id IN "
                        "(SELECT id FROM outbox WHERE id<>? ORDER BY id ASC LIMIT ?)",
                        (row_id, min(excess, OUTBOX_DROP_CHUNK)))
                    dropped = max(d.rowcount, 0)
                    if dropped:
                        # SQL thô: kv_set() lấy lại _lock (không reentrant) -> deadlock.
                        self._cx.execute(
                            "INSERT INTO kv(key, value) VALUES(?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                            (_OUTBOX_DROPPED_KEY, str(self._outbox_dropped + dropped)))
                self._cx.commit()
            except Exception:
                self._cx.rollback()
                raise
            self._outbox_count += 1 - dropped
            self._outbox_dropped += dropped
            return row_id

    def outbox_dropped(self) -> int:
        """Tổng số dòng đã bỏ vì trần EDGE_OUTBOX_MAX_ROWS (bền qua restart)."""
        return self._outbox_dropped

    def outbox_oldest_age_s(self) -> Optional[float]:
        """Tuổi (giây) của dòng outbox cũ nhất; None nếu outbox rỗng."""
        with self._lock:
            row = self._cx.execute(
                "SELECT created_at FROM outbox ORDER BY id ASC LIMIT 1").fetchone()
        return max(time.time() - row[0], 0.0) if row else None

    def outbox_oldest(self, serial: str) -> Optional[dict]:
        with self._lock:
            row = self._cx.execute(
                "SELECT id, bid, seq, payload FROM outbox WHERE serial=? ORDER BY id ASC LIMIT 1",
                (serial,),
            ).fetchone()
        if not row:
            return None
        return {"id": row[0], "bid": row[1], "seq": row[2], "payload": json.loads(row[3])}

    def outbox_serials(self) -> list:
        with self._lock:
            rows = self._cx.execute("SELECT DISTINCT serial FROM outbox").fetchall()
        return [r[0] for r in rows]

    def outbox_delete(self, row_id: int) -> None:
        with self._lock:
            cur = self._cx.execute("DELETE FROM outbox WHERE id=?", (row_id,))
            self._cx.commit()
            # Chỉ trừ khi thực sự xoá 1 dòng: dòng đã bị trần bỏ trước đó thì
            # rowcount=0, không được trừ lần nữa.
            if cur.rowcount == 1:
                self._outbox_count -= 1

    def outbox_count(self) -> int:
        return self._outbox_count

    # ------------------------------------------------------------------
    # acm_nodes / acm_chmap — node ảo + ánh xạ kênh của profile acm (acm_nodes.py).
    # Người gọi PHẢI lọc chuỗi tới từ mạng trước (lone surrogate làm executemany ném
    # UnicodeEncodeError - cả lô hỏng mãi).
    # ------------------------------------------------------------------
    def acm_nodes_load(self) -> tuple:
        with self._lock:
            nodes = self._cx.execute(
                "SELECT serial, acm_serial, state, answer, answer_ts, first_seen "
                "FROM acm_nodes").fetchall()
            chmap = self._cx.execute(
                "SELECT serial, edge_ch, acm_ch FROM acm_chmap").fetchall()
        return nodes, chmap

    def acm_nodes_save(self, nodes: Iterable[tuple], chmap: Iterable[tuple]) -> None:
        """Ghi node (serial, acm_serial, state, answer, answer_ts, first_seen) và dòng ánh xạ
        (serial, edge_ch, acm_ch) trong MỘT giao dịch."""
        with self._lock:
            try:
                self._cx.executemany(
                    "INSERT INTO acm_nodes(serial, acm_serial, state, answer, answer_ts, "
                    "first_seen) VALUES(?,?,?,?,?,?) ON CONFLICT(serial) DO UPDATE SET "
                    "acm_serial=excluded.acm_serial, state=excluded.state, "
                    "answer=excluded.answer, answer_ts=excluded.answer_ts", nodes)
                self._cx.executemany(
                    "INSERT OR IGNORE INTO acm_chmap(serial, edge_ch, acm_ch) VALUES(?,?,?)",
                    chmap)
                self._cx.commit()
            except Exception:
                self._cx.rollback()
                raise

    # ------------------------------------------------------------------
    # acm_outbox — lô hàng đo `_rec` (mỗi dòng = MỘT tin <= 4000 hàng / 400 KB), xoá khi có
    # PUBACK (bước 12). Durable-first: hàng chỉ rời RAM khi đã nằm ở đây.
    # ------------------------------------------------------------------
    def acm_seq_reserve(self, counts: dict) -> dict:
        """Cấp `counts[node]` số seq liên tiếp cho mỗi node Odoo trong MỘT giao dịch; trả
        {node: giá trị bộ đếm TRƯỚC khi cấp} (số thứ i của node = ((last + i - 1) % MAX) + 1).
        Bộ đếm được ghi bền TRƯỚC khi hàng dùng nó vào outbox: crash giữa chừng chỉ để lại
        khoảng trống (vô hại), không bao giờ cấp lại một seq đã dùng. Vòng 1..2^31-1."""
        out = {}
        with self._lock:
            try:
                for node, n in counts.items():
                    if n < 1:
                        continue
                    key = _ACM_SEQ_PREFIX + node
                    row = self._cx.execute(
                        "SELECT seq FROM seq_counter WHERE serial=?", (key,)).fetchone()
                    last = row[0] if row and isinstance(row[0], int) else 0
                    if not 0 <= last <= ACM_SEQ_MAX:      # hàng bị sửa tay: bắt đầu lại từ 0
                        last = 0
                    new_last = ((last + n - 1) % ACM_SEQ_MAX) + 1
                    self._cx.execute(
                        "INSERT INTO seq_counter(serial, seq) VALUES(?,?) "
                        "ON CONFLICT(serial) DO UPDATE SET seq=excluded.seq", (key, new_last))
                    out[node] = last
                self._cx.commit()
            except Exception:
                self._cx.rollback()
                raise
        return out

    def acm_outbox_push(self, batches: list, max_rows: int = 0) -> int:
        """Ghi các lô [(payload_json, n_rows, bytes)] trong MỘT giao dịch. max_rows > 0: giữ tổng
        HÀNG ĐO <= max_rows bằng cách bỏ nguyên lô CŨ NHẤT (không bao giờ bỏ lô vừa ghi), cộng
        số hàng bỏ vào bộ đếm bền `acm_outbox_dropped`; 0 = không giới hạn. Trả số hàng đã bỏ."""
        if not batches:
            return 0
        now = time.time()
        with self._lock:
            try:
                ids = []
                added_rows = added_bytes = 0
                for payload, n_rows, size in batches:
                    cur = self._cx.execute(
                        "INSERT INTO acm_outbox(payload, n_rows, bytes, created_at) VALUES(?,?,?,?)",
                        (payload, n_rows, size, now))
                    ids.append(cur.lastrowid)
                    added_rows += n_rows
                    added_bytes += size
                dropped_rows = dropped_batches = dropped_bytes = 0
                excess = self._acm_rows + added_rows - max_rows if max_rows > 0 else 0
                if excess > 0:
                    marks = ",".join("?" * len(ids))
                    old = self._cx.execute(
                        "SELECT id, n_rows, bytes FROM acm_outbox WHERE id NOT IN (%s) "
                        "ORDER BY id ASC LIMIT ?" % marks, (*ids, OUTBOX_DROP_CHUNK)).fetchall()
                    victims = []
                    for row_id, n_rows, size in old:
                        if dropped_rows >= excess:
                            break
                        victims.append(row_id)
                        dropped_rows += n_rows
                        dropped_bytes += size
                    if victims:
                        self._cx.executemany("DELETE FROM acm_outbox WHERE id=?",
                                             [(v,) for v in victims])
                        dropped_batches = len(victims)
                        # SQL thô: kv_set() lấy lại _lock (không reentrant) -> deadlock.
                        self._cx.execute(
                            "INSERT INTO kv(key, value) VALUES(?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                            (_ACM_DROPPED_KEY, str(self._acm_dropped + dropped_rows)))
                self._cx.commit()
            except Exception:
                self._cx.rollback()
                raise
            self._acm_batches += len(batches) - dropped_batches
            self._acm_rows += added_rows - dropped_rows
            self._acm_bytes += added_bytes - dropped_bytes
            self._acm_dropped += dropped_rows
            return dropped_rows

    def acm_outbox_oldest(self, max_rows: int, max_bytes: int) -> list:
        """Các lô CŨ NHẤT còn lại, tối thiểu một: dừng trước lô làm tổng vượt max_rows/max_bytes.
        Mỗi phần tử {"id","n_rows","bytes","rows"} (rows = danh sách dict đã giải mã). Lô hỏng
        (JSON hỏng / không phải mảng - sửa tay, lỗi đĩa) bị xoá và tính vào số hàng bỏ để không
        bao giờ chặn cả hàng đợi."""
        out, rows_total, bytes_total = [], 0, 0
        with self._lock:
            cur = self._cx.execute(
                "SELECT id, payload, n_rows, bytes FROM acm_outbox ORDER BY id ASC LIMIT 64")
            for row_id, payload, n_rows, size in cur.fetchall():
                if out and (rows_total + n_rows > max_rows or bytes_total + size > max_bytes):
                    break
                try:
                    rows = json.loads(payload)
                    if not isinstance(rows, list):
                        raise ValueError("not an array")
                except ValueError:
                    self._acm_forget_locked(row_id, n_rows, size)
                    continue
                out.append({"id": row_id, "n_rows": n_rows, "bytes": size, "rows": rows})
                rows_total += n_rows
                bytes_total += size
        return out

    def _acm_forget_locked(self, row_id: int, n_rows: int, size: int) -> None:
        """Xoá một lô hỏng, tính vào số hàng bỏ (giữ _lock)."""
        try:
            self._cx.execute("DELETE FROM acm_outbox WHERE id=?", (row_id,))
            self._cx.execute(
                "INSERT INTO kv(key, value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (_ACM_DROPPED_KEY, str(self._acm_dropped + n_rows)))
            self._cx.commit()
        except Exception:
            self._cx.rollback()
            raise
        self._acm_batches -= 1
        self._acm_rows -= n_rows
        self._acm_bytes -= size
        self._acm_dropped += n_rows

    def acm_outbox_delete(self, ids: Iterable[int]) -> None:
        """Xoá các lô đã được hub PUBACK (hoặc đã lọc hết). Chỉ trừ bộ đếm cho dòng THỰC SỰ xoá
        (dòng đã bị trần bỏ trước đó thì không trừ lần hai)."""
        ids = list(ids)
        if not ids:
            return
        with self._lock:
            try:
                marks = ",".join("?" * len(ids))
                gone = self._cx.execute(
                    "SELECT COUNT(*), COALESCE(SUM(n_rows), 0), COALESCE(SUM(bytes), 0) "
                    "FROM acm_outbox WHERE id IN (%s)" % marks, ids).fetchone()
                self._cx.execute("DELETE FROM acm_outbox WHERE id IN (%s)" % marks, ids)
                self._cx.commit()
            except Exception:
                self._cx.rollback()
                raise
            self._acm_batches -= gone[0]
            self._acm_rows -= gone[1]
            self._acm_bytes -= gone[2]

    def acm_outbox_stats(self) -> dict:
        with self._lock:
            row = self._cx.execute(
                "SELECT created_at FROM acm_outbox ORDER BY id ASC LIMIT 1").fetchone()
        return {"batches": self._acm_batches, "rows": self._acm_rows,
                "bytes": self._acm_bytes, "dropped": self._acm_dropped,
                "oldest_age_s": max(time.time() - row[0], 0.0) if row else None}

    # ------------------------------------------------------------------
    # smt_outbox — sự kiện SMT chờ gửi /smt/api/v1/events (smt_uplink.py).
    # payload là JSON của MỘT event đã serialize sẵn (allow_nan=False), gửi
    # đi nguyên văn - bytes dùng cho giới hạn 1 MB/batch và giới hạn outbox.
    # ------------------------------------------------------------------
    def smt_next_seq(self) -> int:
        return self.next_seq(_SMT_SEQ_KEY)

    def smt_outbox_push(self, event_id: str, type_: str, payload: str) -> None:
        raw = payload.encode("utf-8")
        with self._lock:
            self._cx.execute(
                "INSERT INTO smt_outbox(event_id, type, payload, bytes, created_at) "
                "VALUES(?,?,?,?,?)",
                (event_id, type_, payload, len(raw), time.time()),
            )
            self._cx.commit()
            self._smt_count += 1
            self._smt_bytes += len(raw)

    def smt_outbox_batch(self, max_events: int, max_bytes: int) -> list:
        """Các event cũ nhất, dừng trước event làm vượt max_bytes - nhưng luôn
        lấy ít nhất 1 event (event quá lớn tự thành 1 batch, Odoo trả 413 thì
        smt_uplink cách ly nó)."""
        with self._lock:
            rows = self._cx.execute(
                "SELECT event_id, payload, bytes FROM smt_outbox ORDER BY id ASC LIMIT ?",
                (max(1, max_events),),
            ).fetchall()
        out, total = [], 0
        for event_id, payload, size in rows:
            if out and total + size > max_bytes:
                break
            out.append({"event_id": event_id, "payload": payload, "bytes": size})
            total += size
        return out

    def smt_outbox_delete(self, event_ids: Iterable[str]) -> None:
        ids = list(event_ids)
        if not ids:
            return
        with self._lock:
            removed = [self._cx.execute(
                "DELETE FROM smt_outbox WHERE event_id=? RETURNING bytes", (e,)).fetchone()
                for e in ids]
            self._cx.commit()
            for row in removed:
                if row:
                    self._smt_count -= 1
                    self._smt_bytes -= row[0]

    def smt_outbox_stats(self) -> dict:
        with self._lock:
            # id tăng theo thời điểm ghi -> dòng id nhỏ nhất là dòng cũ nhất (tra PK).
            row = self._cx.execute(
                "SELECT created_at FROM smt_outbox ORDER BY id ASC LIMIT 1").fetchone()
            count, size = self._smt_count, self._smt_bytes
        return {"pending": count, "bytes": size,
                "oldest_age_s": round(time.time() - row[0], 1) if row else 0.0}

    def smt_quarantine_move(self, event_id: str, reason: str) -> bool:
        """Chuyển 1 event khỏi outbox sang bảng cách ly trong CÙNG transaction.
        False nếu event không còn trong outbox."""
        with self._lock:
            row = self._cx.execute(
                "SELECT payload, bytes FROM smt_outbox WHERE event_id=?", (event_id,)).fetchone()
            if not row:
                return False
            self._cx.execute(
                "INSERT INTO smt_quarantine(event_id, payload, reason, created_at) "
                "VALUES(?,?,?,?)", (event_id, row[0], reason, time.time()))
            self._cx.execute("DELETE FROM smt_outbox WHERE event_id=?", (event_id,))
            self._cx.commit()
            self._smt_count -= 1
            self._smt_bytes -= row[1]
        return True

    def smt_quarantine_count(self) -> int:
        with self._lock:
            return self._cx.execute("SELECT COUNT(*) FROM smt_quarantine").fetchone()[0]

    # ------------------------------------------------------------------
    # history — phục vụ /api/latest và /api/stats (Odoo -> edge, đồng bộ).
    # ------------------------------------------------------------------
    def history_insert_many(self, rows: Iterable[tuple]) -> None:
        rows = list(rows)
        if not rows:
            return
        with self._lock:
            self._cx.executemany(
                "INSERT INTO history(serial, ch, ts, v, s, q, stable) VALUES(?,?,?,?,?,?,?)",
                rows,
            )
            self._cx.commit()

    def history_latest(self, serial: str, ch: str) -> Optional[dict]:
        with self._lock:
            row = self._cx.execute(
                "SELECT ts, v, s, q, stable FROM history WHERE serial=? AND ch=? "
                "ORDER BY ts DESC LIMIT 1",
                (serial, ch),
            ).fetchone()
        if not row:
            return None
        return {"ts": row[0], "v": row[1], "s": row[2], "q": row[3], "stable": bool(row[4])}

    def history_stats(self, serial: str, ch: str, since_ts: float) -> dict:
        # q=8 (mô phỏng, xem pcm_simulator.py) không tính vào thống kê - giá trị
        # 'hợp lệ nhưng giả' không được làm nhiễu tỷ lệ lỗi/trung bình thực.
        with self._lock:
            row = self._cx.execute(
                "SELECT COUNT(*), "
                "       SUM(CASE WHEN q IN (1, 2) THEN 1 ELSE 0 END), "
                "       AVG(v), MIN(v), MAX(v) "
                "FROM history WHERE serial=? AND ch=? AND ts >= ? AND q != 8",
                (serial, ch, since_ts),
            ).fetchone()
            last_bad = self._cx.execute(
                "SELECT ts FROM history WHERE serial=? AND ch=? AND q IN (1, 2) "
                "ORDER BY ts DESC LIMIT 1",
                (serial, ch),
            ).fetchone()
        samples = row[0] or 0
        return {
            "samples": samples,
            "bad_quality": row[1] or 0,
            "avg": row[2], "min": row[3], "max": row[4],
            "last_stale_at": last_bad[0] if last_bad else None,
        }

    def history_recent(self, limit: int = 50) -> list:
        """Các mục đo gần đây nhất (mỗi serial/channel), mới nhất xếp, dùng
        cho panel 'live activity' ở /setup - KHÔNG lọc theo serial/ch như
        history_latest/history_stats (do phục vụ view tổng hợp nhiều node)."""
        with self._lock:
            rows = self._cx.execute(
                "SELECT serial, ch, ts, v, s, q, stable FROM history "
                "ORDER BY ts DESC, id DESC LIMIT ?",
                (max(1, limit),),
            ).fetchall()
        return [
            {"serial": r[0], "ch": r[1], "ts": r[2], "v": r[3], "s": r[4],
             "q": r[5], "stable": bool(r[6])}
            for r in rows
        ]

    def history_gc(self, older_than_ts: float) -> int:
        with self._lock:
            cur = self._cx.execute("DELETE FROM history WHERE ts < ?", (older_than_ts,))
            self._cx.commit()
            return cur.rowcount
