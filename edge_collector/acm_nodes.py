# -*- coding: utf-8 -*-
"""Node ảo của profile acm (hub Odoo V2): serial/kênh -> tên gửi Odoo, bí mật từng node, danh sách
announce `POST /pcm/v2/edge/nodes`.

Thiết kế: vault `Features/ACM-V2-Edge-Uplink-Design` §4, Plan `acm-edge-upgrade` D13/D16-D18.

- Mọi serial xuất hiện trong `EdgeAgent._on_value` (driver, node HTTP, MQTT) là một node ảo;
  `observe()` được gọi trên ĐƯỜNG NÓNG (có thể từ luồng paho) nên đường nhanh chỉ tra dict, KHÔNG
  ghi SQLite; việc ghi đĩa dồn lại ở `flush()` (vòng announce gọi).
- Serial gửi Odoo = `EDGE_ACM_SERIAL_PREFIX` + serial gốc. Tiền tố bị ĐÓNG BĂNG ở lần announce đầu
  (kv `acm_serial_prefix`); serial sai quy tắc / quá trần bị BỎ, đếm, log một lần - không bao giờ
  đổi tên, và serial đã gán (cột `acm_serial`) không bao giờ đổi.
- Kênh: tên Odoo `^[a-z][a-z0-9_]{0,63}$`, suy ra bằng sanitiser xác định + ánh xạ bền `acm_chmap`
  (trùng tên trong một node -> hậu tố số ổn định). Tên kênh gốc đến từ JSON của node nên có thể
  chứa lone surrogate: tên không mã hoá được UTF-8 bị bỏ TRƯỚC khi chạm SQLite (một chuỗi như vậy
  làm hỏng cả lô ghi, lặp mãi - `.python-skill` Skill-Sqlite-Lone-Surrogate-Bind-Poison-Batch).
- Bí mật từng node: 64 hex do edge sinh, lưu kv `acm_node_secrets`; CHỈ sha256 rời máy, không bao
  giờ vào log/view/payload.
- Câu trả lời `/nodes` cho từng node (`created|updated|claim|refused|invalid`) được lưu và hiện ở /ops.
"""
import hashlib
import hmac
import json
import logging
import re
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

from .acm_client import MAX_SERIALS
from .acm_identity import EDGE_VERSION
from .config import ACM_SERIAL_PREFIX_RE, settings
from .store import Store

_logger = logging.getLogger(__name__)

# Quy tắc phía Odoo (pcm_core tools.py IDENT_RE/KEY_RE, pcm_node_enroll.py HASH_RE).
SERIAL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
SERIAL_MAX = 64
CHANNEL_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}\Z")
CHANNEL_MAX = 64
RAW_CHANNEL_MAX = 128          # tên kênh gốc dài hơn: bỏ (nhãn Odoo cũng cắt ở 128)
_PREFIX_RE = re.compile("(?:" + ACM_SERIAL_PREFIX_RE + r")?\Z")
_SECRET_RE = re.compile(r"^[0-9a-f]{64}\Z")

KV_SECRETS = "acm_node_secrets"  # secret-allow: tên khoá kv, không phải giá trị bí mật
KV_PREFIX = "acm_serial_prefix"
BOARD = "edge_collector"
STATE_PENDING = "pending"      # mới announce; `_down claim_decision`/`node_revoke` (bước 15b) đổi sang dưới
STATE_APPROVED = "approved"
STATE_REVOKED = "revoked"
STATE_REJECTED = "rejected"
BLOCKED_STATES = frozenset((STATE_REVOKED, STATE_REJECTED))   # không dựng hàng mới cho node này
# `claim_decision.status` Odoo gửi (pcm_node_enroll._pcm_decision); giá trị khác bị bỏ, không đoán.
DECISION_STATES = {"approved": STATE_APPROVED, "rejected": STATE_REJECTED}
ANSWERS = frozenset(("created", "updated", "claim", "refused", "invalid"))
ANSWER_UNKNOWN = "unknown"     # Odoo trả giá trị ngoài danh sách trên
_SEEN_CAP = 1024               # số khoá "đã đếm/đã log" tối đa giữ trong RAM
VIEW_NODES_MAX = 200
VIEW_RENAMES_PER_NODE = 8
_LABEL_MAX = 128
_NAME_MAX = 64


def _show(text) -> str:
    """Giá trị lấy từ mạng đưa vào log: repr + cắt, không cho xuống dòng/chuỗi điều khiển."""
    return repr(text[:64] if isinstance(text, str) else type(text).__name__)


def _utf8_ok(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def sanitize_channel(raw: str) -> str:
    """Tên kênh Odoo (`^[a-z][a-z0-9_]{0,63}$`) suy ra xác định từ tên gốc: chữ thường, ký tự
    ngoài [a-z0-9_] -> `_`, thêm `c_` đầu khi không bắt đầu bằng chữ cái, cắt 64."""
    text = re.sub(r"[^a-z0-9_]", "_", raw.lower())
    if not ("a" <= text[:1] <= "z"):
        text = "c_" + text
    return text[:CHANNEL_MAX]


def _unique(base: str, taken: set) -> str:
    if base not in taken:
        return base
    n = 2
    while True:
        suffix = "_%d" % n
        candidate = base[:CHANNEL_MAX - len(suffix)] + suffix
        if candidate not in taken:
            return candidate
        n += 1


def _printable(text: str, limit: int) -> str:
    return "".join(c for c in text if c.isprintable()).strip()[:limit]


class _Node:
    __slots__ = ("serial", "acm_serial", "state", "answer", "answer_ts", "first_seen",
                 "last_seen", "chmap")

    def __init__(self, serial: str, now: float):
        self.serial = serial
        self.acm_serial = ""
        self.state = STATE_PENDING
        self.answer = ""
        self.answer_ts = 0.0
        self.first_seen = now
        self.last_seen = now
        self.chmap: dict = {}          # tên kênh gốc -> tên Odoo


@dataclass
class Announce:
    serials: list      # toàn bộ serial Odoo của edge này (gửi kèm MỖI lô)
    entries: list      # một dict mỗi node, đúng schema pcm_node_announce
    digest: str        # sha256 của entries: đổi = có gì mới để gửi


class AcmNodes:
    def __init__(self, store: Store, clock: Callable[[], float] = time.time):
        self._store = store
        self._clock = clock
        self._lock = threading.Lock()
        self._nodes: dict = {}
        self._dirty_nodes: set = set()
        self._dirty_chmap: list = []
        self._rejected: set = set()
        self._secrets: Optional[dict] = None
        self._frozen: Optional[str] = None
        self._prefix_warned = False
        self._bad_prefix_logged: Optional[str] = None   # tiền tố sai đã log (log MỘT lần mỗi giá trị)
        self._version = 0                   # tăng khi node/kênh/serial đổi: khoá của _cache
        self._cache: Optional[tuple] = None  # (version, Announce) lần dựng gần nhất
        self.load_error = False
        self.overflow = False
        self.auto_approve: Optional[bool] = None   # công tắc `_down auto_approve` (chỉ hiển thị; None = chưa nhận)
        self.dropped_nodes = 0       # node mới bị bỏ vì vượt trần EDGE_ACM_MAX_NODES
        self.dropped_channels = 0    # kênh mới bị bỏ vì vượt trần EDGE_ACM_MAX_CHANNELS
        self.invalid = 0             # serial/kênh sai quy tắc tên (bỏ, không đổi tên)
        self._load()

    # ------------------------------------------------------------------
    # nạp từ SQLite / kv
    # ------------------------------------------------------------------
    def _load(self) -> None:
        try:
            nodes, chmap = self._store.acm_nodes_load()
            frozen = self._store.kv_get(KV_PREFIX)
        except Exception:                                            # noqa: BLE001
            # Không đọc được thì KHÔNG chạy với bảng rỗng (ánh xạ kênh sẽ lệch so với đã lưu):
            # fail-closed cho riêng phần node acm, đo lường/history vẫn chạy.
            _logger.exception("profile acm: không đọc được node/kênh đã lưu - tạm tắt announce")
            self.load_error = True
            return
        now = self._clock()
        for serial, acm_serial, state, answer, answer_ts, first_seen in nodes:
            if not (isinstance(serial, str) and SERIAL_RE.match(serial)):
                continue
            node = _Node(serial, float(first_seen) if isinstance(first_seen, (int, float)) else now)
            if isinstance(acm_serial, str) and (acm_serial == "" or SERIAL_RE.match(acm_serial)):
                node.acm_serial = acm_serial
            node.state = state if isinstance(state, str) and state else STATE_PENDING
            node.answer = answer if answer in ANSWERS or answer == ANSWER_UNKNOWN else ""
            node.answer_ts = float(answer_ts) if isinstance(answer_ts, (int, float)) else 0.0
            self._nodes[serial] = node
        for serial, edge_ch, acm_ch in chmap:
            if not (isinstance(edge_ch, str) and isinstance(acm_ch, str)
                    and CHANNEL_RE.match(acm_ch)):
                continue
            node = self._nodes.get(serial)
            if node is None:
                if not (isinstance(serial, str) and SERIAL_RE.match(serial)):
                    continue
                node = self._nodes[serial] = _Node(serial, now)
            node.chmap[edge_ch] = acm_ch
        if isinstance(frozen, dict) and isinstance(frozen.get("prefix"), str):
            self._frozen = frozen["prefix"]
        # Tiền tố đã lưu hỏng, hoặc mất trong khi node vẫn giữ serial đã gán: tiền tố mới sẽ đẻ
        # serial trùng/đổi tên -> fail-closed (không announce), không âm thầm sửa.
        if (self._frozen is not None and not _PREFIX_RE.match(self._frozen)) or (
                self._frozen is None and any(n.acm_serial for n in self._nodes.values())):
            _logger.error("profile acm: tiền tố serial đã lưu hỏng/mất - tạm tắt announce")
            self.load_error = True

    # ------------------------------------------------------------------
    # đường nóng: gọi từ _on_value (có thể từ luồng paho)
    # ------------------------------------------------------------------
    def observe(self, serial, ch) -> None:
        node = self._nodes.get(serial) if isinstance(serial, str) else None
        if node is not None and isinstance(ch, str) and ch in node.chmap:
            node.last_seen = self._clock()
            return
        self._observe_slow(serial, ch)

    def known(self, serial, ch) -> bool:
        """Đường nóng (mọi luồng, chỉ tra dict): cặp này đã có ánh xạ kênh? Sai tên/vượt trần
        thì False - đường đo bỏ qua, chỉ còn history (D18)."""
        node = self._nodes.get(serial) if isinstance(serial, str) else None
        return node is not None and isinstance(ch, str) and ch in node.chmap

    def wire(self, serial, ch) -> Optional[tuple]:
        """(serial Odoo, mã kênh Odoo) để dựng hàng `_rec`, hoặc None: chưa có serial Odoo (tên
        quá dài/trùng sau khi thêm tiền tố), kênh chưa ánh xạ, hoặc node đã bị thu hồi/từ chối.
        Chỉ tra dict. Người gọi PHẢI `assign_serials()` + `flush()` trước (tên nằm trên đĩa
        trước khi hàng dùng nó vào outbox)."""
        node = self._nodes.get(serial) if isinstance(serial, str) else None
        if node is None or not node.acm_serial or node.state in BLOCKED_STATES:
            return None
        acm_ch = node.chmap.get(ch) if isinstance(ch, str) else None
        return (node.acm_serial, acm_ch) if acm_ch else None

    def hub_nodes(self) -> Optional[list]:
        """Node có serial Odoo và chưa bị thu hồi/từ chối, để báo diện trên hub (`_state`/`_birth`/
        `_claim`): [{acm_serial, serial, name, state, channel, secret_sha256}], theo acm_serial.
        Bí mật được sinh/ghi bền như announce (cùng `prepare`); chỉ sha256 đi ra. None = CHƯA sẵn sàng
        (load_error / không ghi được: lý do đã log) - khác với [] = không có node nào."""
        announce = self.prepare()
        if announce is None:
            return None
        hashes = {e["serial"]: e["secret_sha256"] for e in announce.entries}
        with self._lock:
            return [{"acm_serial": n.acm_serial, "serial": n.serial, "name": n.serial[:_NAME_MAX],
                     "state": n.state, "channel": next(iter(n.chmap), ""),
                     "secret_sha256": hashes[n.acm_serial]}
                    for n in sorted(self._nodes.values(), key=lambda n: n.acm_serial)
                    if n.acm_serial in hashes and n.state not in BLOCKED_STATES]

    def blocked_serials(self) -> set:
        """Serial Odoo của node bị thu hồi/từ chối: lúc DRAIN, hàng đã xếp hàng của chúng bị lọc."""
        with self._lock:
            return {n.acm_serial for n in self._nodes.values()
                    if n.acm_serial and n.state in BLOCKED_STATES}

    def _observe_slow(self, serial, ch) -> None:
        if self.load_error:
            return
        with self._lock:
            if not isinstance(serial, str) or not isinstance(ch, str):
                self._reject("invalid", ("type", type(serial).__name__, type(ch).__name__),
                             "serial/kênh không phải chuỗi")
                return
            now = self._clock()
            node = self._nodes.get(serial)
            if node is None:
                if not self._serial_ok(serial):
                    self._reject("invalid", ("serial", serial[:SERIAL_MAX + 1]),
                                 "serial %s sai quy tắc tên Odoo (hoặc cộng tiền tố quá 64 ký tự)"
                                 % _show(serial))
                    return
                if len(self._nodes) >= self._node_cap():
                    self._reject("node_cap", ("serial", serial),
                                 "node %s vượt trần EDGE_ACM_MAX_NODES" % _show(serial))
                    return
            elif ch in node.chmap:
                node.last_seen = now
                return
            # Kênh được kiểm tra TRƯỚC khi tạo node: node chỉ có kênh sai không được thành một
            # node rỗng ở Odoo.
            if not ch or len(ch) > RAW_CHANNEL_MAX or not _utf8_ok(ch):
                self._reject("invalid", ("ch", serial, ch[:RAW_CHANNEL_MAX + 1]),
                             "kênh %s của node %s rỗng, dài quá %d ký tự hoặc không mã hoá được"
                             % (_show(ch), _show(serial), RAW_CHANNEL_MAX))
                return
            if node is not None and len(node.chmap) >= max(settings.acm_max_channels, 1):
                self._reject("channel_cap", ("ch", serial, ch),
                             "kênh %s của node %s vượt trần EDGE_ACM_MAX_CHANNELS"
                             % (_show(ch), _show(serial)))
                return
            if node is None:
                node = self._nodes[serial] = _Node(serial, now)
            acm_ch = _unique(sanitize_channel(ch), set(node.chmap.values()))
            node.chmap[ch] = acm_ch
            self._dirty_chmap.append((serial, ch, acm_ch))
            self._dirty_nodes.add(serial)
            self._version += 1
            node.last_seen = now

    def _node_cap(self) -> int:
        return min(max(settings.acm_max_nodes, 1), MAX_SERIALS)

    def _prefix(self) -> str:
        return self._frozen if self._frozen is not None else settings.acm_serial_prefix

    def _serial_ok(self, serial: str) -> bool:
        return (bool(SERIAL_RE.match(serial))
                and len(self._prefix()) + len(serial) <= SERIAL_MAX)

    def _reject(self, kind: str, key: tuple, message: str) -> None:
        """Đếm + log MỘT lần cho mỗi khoá (tập khoá có trần: đầy thì ngừng đếm thêm).
        Gọi khi đang giữ `self._lock`."""
        if key in self._rejected:
            return
        if len(self._rejected) >= _SEEN_CAP:
            self.overflow = True
            return
        self._rejected.add(key)
        if kind == "node_cap":
            self.dropped_nodes += 1
        elif kind == "channel_cap":
            self.dropped_channels += 1
        else:
            self.invalid += 1
        _logger.warning("profile acm: bỏ qua - %s", message)

    # ------------------------------------------------------------------
    # ghi bền
    # ------------------------------------------------------------------
    def flush(self) -> bool:
        with self._lock:
            rows = []
            for serial in self._dirty_nodes:
                n = self._nodes.get(serial)
                if n is not None:
                    rows.append((n.serial, n.acm_serial, n.state, n.answer, n.answer_ts,
                                 n.first_seen))
            chmap = list(self._dirty_chmap)
            self._dirty_nodes.clear()
            self._dirty_chmap.clear()
        if not rows and not chmap:
            return True
        try:
            self._store.acm_nodes_save(rows, chmap)
        except Exception:                                            # noqa: BLE001
            _logger.exception("profile acm: không ghi được node/kênh")
            with self._lock:
                self._dirty_nodes.update(r[0] for r in rows)
                self._dirty_chmap[:0] = chmap
            return False
        return True

    def _freeze_prefix(self) -> bool:
        current = settings.acm_serial_prefix
        if self._frozen is None:
            if not _PREFIX_RE.match(current):
                # Gọi lại mỗi nhịp flush (1 s) và announce (10 s): log MỘT lần cho mỗi giá trị sai.
                if self._bad_prefix_logged != current:
                    self._bad_prefix_logged = current
                    _logger.error("profile acm: EDGE_ACM_SERIAL_PREFIX không hợp lệ - chưa announce")
                return False
            try:
                self._store.kv_set(KV_PREFIX, {"prefix": current})
            except Exception:                                        # noqa: BLE001
                _logger.exception("profile acm: không ghi được tiền tố serial")
                return False
            self._frozen = current
        elif current != self._frozen and not self._prefix_warned:
            self._prefix_warned = True
            _logger.warning("profile acm: EDGE_ACM_SERIAL_PREFIX đã đổi sau lần announce đầu - "
                            "giữ tiền tố cũ (serial đã gửi Odoo không bao giờ đổi tên)")
        return True

    def _ensure_secrets(self, acm_serials) -> bool:
        if self._secrets is None:
            try:
                raw = self._store.kv_get(KV_SECRETS)
            except Exception:                                        # noqa: BLE001
                _logger.exception("profile acm: không đọc được bí mật node")
                return False
            if raw is not None and not isinstance(raw, dict):
                # Hỏng: sinh lại sẽ ĐỔI danh tính mọi node ở Odoo (thành claim) - dừng, báo lỗi.
                _logger.error("profile acm: kv %s hỏng - không announce", KV_SECRETS)
                return False
            loaded = {k: v for k, v in (raw or {}).items()
                      if isinstance(k, str) and isinstance(v, str) and _SECRET_RE.match(v)}
            if len(loaded) != len(raw or {}):
                # Mục hỏng: sinh lại bí mật = ĐỔI danh tính node ở Odoo (thành claim) - dừng, báo lỗi.
                _logger.error("profile acm: kv %s có mục hỏng - không announce", KV_SECRETS)
                return False
            self._secrets = loaded
        missing = [s for s in acm_serials if s not in self._secrets]
        if not missing:
            return True
        updated = dict(self._secrets)
        for serial in missing:
            updated[serial] = secrets.token_hex(32)
        try:
            self._store.kv_set(KV_SECRETS, updated)
        except Exception:                                            # noqa: BLE001
            _logger.exception("profile acm: không ghi được bí mật node")
            return False
        self._secrets = updated
        return True

    def _needs_serial(self) -> bool:
        with self._lock:
            return any(not n.acm_serial and n.answer != "invalid" for n in self._nodes.values())

    def assign_serials(self) -> bool:
        """Đóng băng tiền tố (lần đầu cần đặt tên) và gán serial Odoo cho node chưa có. Dùng cho
        CẢ announce (`prepare`) lẫn dựng hàng đo (AcmRows): tên đầu tiên đi ra khỏi tiến trình -
        lần announce hoặc lần flush hàng đo đầu tiên, cái nào tới trước - chốt tiền tố cho mãi mãi.
        False = chưa làm được (load_error, tiền tố sai, không ghi được kv); người gọi thử lại sau.
        Chưa có node nào cần serial và chưa đóng băng thì KHÔNG đóng băng."""
        if self.load_error:
            return False
        if self._frozen is None and not self._needs_serial():
            return True
        if not self._freeze_prefix():
            return False
        prefix = self._frozen or ""
        with self._lock:
            taken = {n.acm_serial for n in self._nodes.values() if n.acm_serial}
            for node in self._nodes.values():
                if node.acm_serial or node.answer == "invalid":
                    continue
                candidate = prefix + node.serial
                if (SERIAL_RE.match(candidate) and len(candidate) <= SERIAL_MAX
                        and candidate not in taken):
                    node.acm_serial = candidate
                    taken.add(candidate)
                else:
                    node.answer = "invalid"        # cục bộ: tiền tố làm serial quá dài/trùng
                    self._reject("invalid", ("serial", node.serial),
                                 "serial %s thêm tiền tố vượt 64 ký tự hoặc trùng" % _show(node.serial))
                self._dirty_nodes.add(node.serial)
                self._version += 1
        return True

    # ------------------------------------------------------------------
    # announce
    # ------------------------------------------------------------------
    def prepare(self) -> Optional[Announce]:
        """Gán serial Odoo cho node mới, ghi bền mọi thứ (serial + bí mật PHẢI nằm trên đĩa
        trước khi gửi), dựng danh sách announce. None = chưa sẵn sàng (lý do đã log)."""
        if self.load_error or not self.flush():
            return None
        if self._frozen is None and not self._needs_serial():
            # Chưa có node nào để gán serial: KHÔNG đóng băng tiền tố (operator còn thời gian đặt
            # EDGE_ACM_SERIAL_PREFIX trước lần dùng tên đầu tiên - xem assign_serials()).
            return Announce([], [], "")
        if not self.assign_serials():
            return None
        with self._lock:
            version = self._version
            cached = self._cache
            if cached is not None and cached[0] == version:
                return cached[1]
            ready = sorted((n for n in self._nodes.values() if n.acm_serial),
                           key=lambda n: n.acm_serial)[:MAX_SERIALS]
        if not self.flush():
            return None
        if not self._ensure_secrets([n.acm_serial for n in ready]):
            return None
        entries = []
        node_secrets = self._secrets or {}
        with self._lock:
            for node in ready:
                channels = sorted(node.chmap.items(), key=lambda kv: kv[1])
                entries.append({
                    "serial": node.acm_serial,
                    "secret_sha256": hashlib.sha256(
                        node_secrets[node.acm_serial].encode("ascii")).hexdigest(),
                    "birth": {"fw": EDGE_VERSION, "board": BOARD},
                    "meta": {
                        "name": node.serial[:_NAME_MAX],
                        "channels": [{"code": code, "label": _printable(raw, _LABEL_MAX),
                                      "kind": "measure", "dtype": "float"}
                                     for raw, code in channels],
                    },
                    "seen": {item[1]: {"kind": "measure", "dtype": "float"}
                             for item in channels},
                })
        # Kênh có thể vừa được observe() thêm (luồng khác) trong lúc dựng: ghi bền NGAY để mọi thứ
        # nằm trong `entries` đã nằm trên đĩa trước khi gửi (ánh xạ tên không bao giờ đổi).
        if not self.flush():
            return None
        digest = hashlib.sha256(json.dumps(
            entries, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        announce = Announce([e["serial"] for e in entries], entries, digest)
        self._cache = (version, announce)    # nhãn version có từ TRƯỚC khi dựng: lệch chỉ gây dựng lại
        return announce

    def record_answers(self, answers: dict) -> None:
        """`answers`: {serial Odoo: trạng thái} của các node vừa được gửi và Odoo đã trả lời."""
        now = self._clock()
        changed = []
        with self._lock:
            by_acm = {n.acm_serial: n for n in self._nodes.values() if n.acm_serial}
            for acm_serial, what in answers.items():
                node = by_acm.get(acm_serial)
                if node is None:
                    continue
                what = what if what in ANSWERS else ANSWER_UNKNOWN
                if what != node.answer:
                    changed.append((node.serial, what))
                node.answer, node.answer_ts = what, now
                self._dirty_nodes.add(node.serial)
        for serial, what in changed:
            if what != "created" and what != "updated":
                _logger.warning("profile acm: Odoo trả %r cho node %s - xử lý trong Odoo "
                                "(claim/duyệt); tên đã gửi không bao giờ đổi", what, _show(serial))
        self.flush()

    # ------------------------------------------------------------------
    # quyết định từ Odoo qua `_down` (bước 15b). Serial/kênh trong tin là serial/kênh ODOO.
    # ------------------------------------------------------------------
    def _by_acm_serial(self, acm_serial) -> Optional["_Node"]:
        """Gọi khi đang giữ `self._lock`."""
        if not (isinstance(acm_serial, str) and acm_serial):
            return None
        for node in self._nodes.values():
            if node.acm_serial == acm_serial:
                return node
        return None

    def _set_state(self, node: "_Node", state: str) -> str:
        """Gọi khi đang giữ `self._lock`. `applied` | `unchanged`."""
        if node.state == state:
            return "unchanged"
        node.state = state
        self._dirty_nodes.add(node.serial)
        self._version += 1
        return "applied"

    def apply_decision(self, acm_serial, status, secret_sha256) -> str:
        """`claim_decision` của Odoo. CHỈ áp khi `secret_sha256` khớp bí mật CỦA node này: Odoo cũng
        gửi `rejected` kèm khóa của một yêu cầu khác (khóa mới/edge khác) trong khi node vẫn chạy
        đã duyệt - tin đó không phải về node này. Trả mã ngắn để log: `applied` | `unchanged` |
        `bad_status` | `bad_secret` | `unknown_node` | `no_secret` | `secret_mismatch` | `error`."""
        state = DECISION_STATES.get(status) if isinstance(status, str) else None
        if state is None:
            return "bad_status"
        if not (isinstance(secret_sha256, str) and _SECRET_RE.match(secret_sha256)):
            return "bad_secret"
        if self.load_error or not self._ensure_secrets([]):
            return "error"
        with self._lock:
            node = self._by_acm_serial(acm_serial)
            if node is None:
                return "unknown_node"
            own = (self._secrets or {}).get(node.acm_serial)
            if own is None:
                return "no_secret"
            own_hash = hashlib.sha256(own.encode("ascii")).hexdigest()
            if not hmac.compare_digest(own_hash, secret_sha256):
                return "secret_mismatch"
            result = self._set_state(node, state)
        self.flush()
        return result

    def revoke(self, acm_serial) -> str:
        """`node_revoke` của Odoo: ngừng dựng hàng/báo diện cho node (hàng đã xếp hàng bị lọc lúc
        xả). `applied` | `unchanged` | `unknown_node`."""
        with self._lock:
            node = self._by_acm_serial(acm_serial)
            if node is None:
                return "unknown_node"
            result = self._set_state(node, STATE_REVOKED)
        self.flush()
        return result

    def command_target(self, acm_serial, acm_ch) -> Optional[tuple]:
        """Ánh xạ NGƯỢC (serial Odoo, kênh Odoo) -> (serial gốc, tên kênh gốc, trạng thái node) cho
        `_down cmd`; None nếu node/kênh không có. Tên kênh gốc là tên trong file nguồn."""
        if not isinstance(acm_ch, str):
            return None
        with self._lock:
            node = self._by_acm_serial(acm_serial)
            if node is None:
                return None
            for raw, code in node.chmap.items():
                if code == acm_ch:
                    return node.serial, raw, node.state
        return None

    # ------------------------------------------------------------------
    # hiển thị (không có bí mật; tên node/kênh đến từ mạng -> người gọi phải escape)
    # ------------------------------------------------------------------
    def view(self) -> dict:
        with self._lock:
            # Node có vấn đề (Odoo trả refused/claim/invalid/unknown) lên đầu: 200 dòng đầu không
            # được che mất đúng thứ cần thấy.
            nodes = sorted(self._nodes.values(), key=lambda n: (
                0 if n.answer in ("refused", "claim", "invalid", ANSWER_UNKNOWN) else 1, n.serial))
            items = []
            for n in nodes[:VIEW_NODES_MAX]:
                renamed = [[raw, code] for raw, code in sorted(n.chmap.items()) if raw != code]
                items.append({
                    "serial": n.serial, "acm_serial": n.acm_serial, "state": n.state,
                    "answer": n.answer, "channels": len(n.chmap),
                    "renamed": renamed[:VIEW_RENAMES_PER_NODE],
                })
            return {
                "total": len(nodes),
                "channels": sum(len(n.chmap) for n in nodes),
                "dropped_nodes": self.dropped_nodes,
                "dropped_channels": self.dropped_channels,
                "invalid": self.invalid,
                "overflow": self.overflow,
                "load_error": self.load_error,
                "auto_approve": self.auto_approve,
                "prefix": self._prefix(),
                "prefix_frozen": self._frozen is not None,
                "items": items,
            }
