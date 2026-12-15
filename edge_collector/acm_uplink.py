# -*- coding: utf-8 -*-
"""Đường gửi lên hub Odoo V2 (pcm_ppd_pod) - profile EDGE_UPLINK_PROFILE=acm.

KHUNG + ĐỊNH DANH + VÒNG ĐĂNG KÝ (plan acm-edge-upgrade, bước 6-7b). Các phần còn lại được
thêm dần ở các bước sau (xem vault Features/ACM-V2-Edge-Uplink-Design): cấu hình nguồn cục bộ
(9), thông báo node (10), outbox `acm_outbox` + kết nối hub MQTT-over-WSS (11-12), lệnh
`_down` (15).

Vòng đăng ký (`_enrol_loop` -> `step()`), mỗi lần lặp trả về số giây phải ngủ:

    new --register--> pending --(admin duyệt)--> active
                         |                          |
                         +--> rejected / revoked <--+      (dừng: chỉ thăm dò chậm)
    mọi trạng thái đã đăng ký --/status trả "unknown"--> new (đăng ký lại, đúng 1 lần/khoảng chờ)

Bất biến an toàn (reviewer 7a, điều kiện 1-5):
- /register tốn 1 trong 10 lượt/giờ/IP của Odoo và sau nginx mọi edge dùng chung một bucket,
  nên: đăng ký MỘT lần rồi thăm dò /status (không bị rate-limit); hai lần /register cách nhau
  >= REGISTER_MIN_GAP_S (360 s = 3600/10) KỂ CẢ khi restart - mốc `next_register_ts` được ghi
  vào kv TRƯỚC khi gửi (ghi không được -> không gửi). Lỗi thì lùi mũ tới 1 giờ.
- Vòng lặp có `except Exception` riêng: không dựa vào việc AcmClient không bao giờ ném.
- Không log nguyên AcmResult/khóa; chỉ log mã lỗi ngắn (AcmResult.error đã là mã cố định).
- `KIND_REFUSED` ở /status (kể cả ERR_HUB_URL) KHÔNG làm đăng ký lại.

Fail-closed: EDGE_ACM_URL rỗng -> profile acm không làm gì cả.
"""
import asyncio
import logging
import math
import random
import time
from typing import Callable, Optional

from .acm_client import (ERR_HUB_URL, KIND_CONFIG, KIND_FAILED, KIND_OK, KIND_REFUSED,
                         KIND_TRANSIENT, KIND_UNKNOWN, AcmClient, AcmResult, AcmStatus)
from .acm_drain import AcmDrain
from .acm_hub import CODE_RE as HUB_CODE_RE
from .acm_hub_link import HubLink
from .acm_identity import CODE_HINT_RE, AcmIdentity, load_or_create_identity
from .acm_nodes import Announce, AcmNodes
from .config import normalize_acm_url, normalize_hub_url, settings
from .store import Store

_logger = logging.getLogger("edge.acm_uplink")

KV_STATE = "acm_state"

STATE_NEW = "new"
STATE_REGISTERING = "registering"
STATE_PENDING = "pending"
STATE_ACTIVE = "active"
STATE_REJECTED = "rejected"
STATE_REVOKED = "revoked"
_SERVER_STATES = frozenset((STATE_PENDING, STATE_ACTIVE, STATE_REJECTED, STATE_REVOKED))

# Sàn giữa hai lần /register: 3600 s / 10 lượt = 360 s -> không bao giờ quá 10 lần/giờ.
REGISTER_MIN_GAP_S = 360.0
REGISTER_BACKOFF_CAP_S = 3600.0
_REGISTER_JITTER = (1.0, 1.2)            # chỉ nhân LÊN: không bao giờ dưới sàn
_REGISTER_WAIT_MAX_S = REGISTER_BACKOFF_CAP_S * _REGISTER_JITTER[1]   # kẹp mốc đọc từ kv
# Trần theo cửa sổ trượt: tối đa 3 /register mỗi giờ (bucket 10/giờ/IP của Odoo dùng chung cho cả
# đội edge sau nginx). Sàn 360 s chặn từng cặp; trần này chặn kiểu ok/unknown xen kẽ liên tục.
REGISTER_MAX_PER_HOUR = 3
REGISTER_WINDOW_S = 3600.0
_REGISTER_TIMES_MAX = 10                 # số mốc tối đa đọc từ kv
# Thăm dò /status.
POLL_PENDING_START_S = 10.0              # 10 -> 20 -> 40 -> 60 khi đang chờ duyệt
POLL_CAP_S = 60.0                        # pending (đã leo hết) / active
POLL_TERMINAL_S = 300.0                  # rejected / revoked / bị từ chối cứng
_POLL_JITTER = (0.9, 1.1)
POLL_ERROR_BASE_S = 10.0                 # lỗi tạm thời: 10 -> 300 s
POLL_ERROR_CAP_S = 300.0
FAILED_BASE_S = 60.0                     # lỗi không nhận ra (thường dai dẳng): 60 -> 600 s
FAILED_CAP_S = 600.0
_BACKOFF_JITTER = (0.8, 1.2)
CONFIG_RECHECK_S = 30.0                  # EDGE_ACM_URL hỏng: không có request nào, chờ cấu hình
LOOP_ERROR_SLEEP_S = 60.0                # vòng lặp tự bắt lỗi bất ngờ
LOOP_MIN_SLEEP_S = 1.0                   # sàn mọi lần ngủ của vòng (phòng thủ chiều sâu)
_TEXT_MAX = 200
_COUNTER_MAX = 60                        # kẹp bộ đếm đọc từ kv (2**60 vẫn là số hữu hạn)
ANNOUNCE_CHECK_S = 10.0                  # vòng announce: chờ việc mới (node/kênh mới, chưa active)
ANNOUNCE_RESEND_S = 600.0                # gửi lại danh sách dù không đổi (digest)
ANNOUNCE_STOPPED_S = 3600.0              # /nodes 404 = Odoo không hỗ trợ: dừng (chỉ còn ngủ)
# Odoo giới hạn 50 node/lần nhưng chính nó ghi chú "edge gửi 20" (mỗi node có thể kéo tới 64
# pcm.channel + 1 savepoint; 50 node trong một request dễ vượt read timeout 30 s của client).
ANNOUNCE_BATCH = 20


def _sane_delay(delay) -> float:
    if not isinstance(delay, (int, float)) or not math.isfinite(delay):
        delay = LOOP_ERROR_SLEEP_S
    return max(LOOP_MIN_SLEEP_S, float(delay))   # <= 0 không được làm vòng quay vòng


def _clean(value) -> str:
    if not isinstance(value, str):
        return ""
    return "".join(c for c in value if c.isprintable()).strip()[:_TEXT_MAX]


def _timestamp(value) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    try:
        value = float(value)
    except OverflowError:                 # int quá lớn (kv sửa tay): coi như hỏng
        return 0.0
    return value if math.isfinite(value) and value >= 0 else 0.0


def _counter(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return min(max(value, 0), _COUNTER_MAX)


class AcmUplink:
    def __init__(self, store: Store, client_factory: Optional[Callable[[], AcmClient]] = None,
                 clock: Callable[[], float] = time.time,
                 rand: Callable[[float, float], float] = random.uniform,
                 hub_factory: Optional[Callable[..., object]] = None):
        """`client_factory`/`clock`/`rand`/`hub_factory`: chỉ để test (MockTransport, đồng hồ giả,
        jitter cố định, hub giả không mở mạng). Đồng hồ là giờ treo tường (time.time) vì mốc
        `next_register_ts` phải sống qua restart."""
        self.store = store
        self.identity: Optional[AcmIdentity] = None
        self.client: Optional[AcmClient] = None
        self._client_factory = client_factory
        self._clock = clock
        self._rand = rand
        self._init_failed = False
        self._task: Optional[asyncio.Task] = None
        self._stopping = asyncio.Event()
        # --- trạng thái đăng ký (phần ghi bền vào kv KV_STATE) ---
        self._registered = False
        self._state = STATE_NEW
        self._code = ""
        self._name = ""
        self._note = ""
        self._hub_url = ""
        self._last_register_ts = 0.0
        self._next_register_ts = 0.0
        self._register_times: list = []   # mốc các lần /register trong cửa sổ 1 giờ gần nhất
        self._register_fails = 0
        self._unknown_streak = 0
        # --- chỉ trong bộ nhớ ---
        self._phase = ""                  # "registering" khi /register đang bay
        self._error = ""                  # mã lỗi ngắn của lần gọi gần nhất (rỗng = ổn)
        self._poll_fails = 0
        self._failed_streak = 0
        self._pending_polls = 0
        self._next_attempt_ts = 0.0
        self._persisted: Optional[dict] = None
        # --- node ảo + announce /nodes (bước 10): trạng thái chỉ trong bộ nhớ ---
        self.nodes = AcmNodes(store, clock=clock)
        self._nodes_task: Optional[asyncio.Task] = None
        self._ann_digest = ""
        self._ann_last_ok_ts = 0.0
        self._ann_error = ""
        self._ann_fails = 0
        self._ann_failed_streak = 0
        self._ann_unsupported = False
        self._ann_exc_logged: set = set()
        # --- kết nối hub MQTT + báo diện node (bước 12a) ---
        link_args = {"hub_factory": hub_factory} if hub_factory is not None else {}
        self.link = HubLink(self._hub_target, lambda: self.identity.key if self.identity else "",
                            self.nodes, **link_args)
        self._hub_task: Optional[asyncio.Task] = None
        # --- xả acm_outbox lên hub (bước 12b) ---
        self.drain = AcmDrain(store, self.nodes, lambda: self.link.hub,
                              replay_window_fn=lambda: settings.acm_replay_window_s)
        self.link.on_ack = self.drain.acked
        self._drain_task: Optional[asyncio.Task] = None
        self._down = None                     # AcmDown (bước 15b), gắn qua attach()
        self._stats_warned_at: Optional[float] = None   # throttle log lỗi thống kê outbox của /healthz

    def attach(self, rows=None, birth_fn: Optional[Callable[[str, str], dict]] = None,
               down=None) -> None:
        """Gắn phần của EdgeAgent mà AcmUplink không tự có: liveness của AcmRows (online/offline
        của node), hàm dựng `config` cho `_birth` (nguồn của node) và bộ xử lý `_down` (AcmDown)."""
        if rows is not None:
            self.link.liveness = rows.liveness
        if birth_fn is not None:
            self.link.birth_fn = birth_fn
        if down is not None:
            self._down = down
            self.link.on_down = down.handle

    def _hub_target(self) -> Optional[tuple]:
        """(mã edge, URL hub) khi ĐƯỢC PHÉP kết nối: đang active, có URL wss, mã hợp lệ. Rời
        trạng thái active (rejected/revoked) -> None -> HubLink dừng hub."""
        url = self.hub_url
        if self._state != STATE_ACTIVE or not url or not HUB_CODE_RE.match(self._code or ""):
            return None
        return self._code, url

    # ------------------------------------------------------------------
    # vòng đời
    # ------------------------------------------------------------------
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return                       # đã chạy: không sinh vòng thứ hai mồ côi
        if not normalize_acm_url(settings.acm_url):
            _logger.warning("profile acm: EDGE_ACM_URL rỗng hoặc không phải https:// - không kết nối "
                            "tới Odoo V2 (đặt URL https:// trên /setup rồi restart)")
            return
        try:
            identity = load_or_create_identity(self.store)
            client = (self._client_factory or AcmClient)()
        except Exception:                                            # noqa: BLE001
            # Không có khóa lưu bền thì không được tiếp tục (xem load_or_create_identity);
            # lỗi không được làm sập cả EdgeAgent.start(). Traceback không chứa khóa.
            self._init_failed = True
            self.identity = None
            self.client = None
            _logger.exception("profile acm: không khởi tạo được định danh - không kết nối Odoo V2")
            return
        self.identity = identity
        self.client = client
        self._load_state()
        self._stopping.clear()
        if self._down is not None:
            self._down.start()            # mở lại việc nhận lệnh sau một stop()
        self._task = asyncio.create_task(self._enrol_loop())
        self._task.add_done_callback(self._on_loop_done)
        self._nodes_task = asyncio.create_task(self._announce_loop())
        self._nodes_task.add_done_callback(self._on_nodes_loop_done)
        self._hub_task = asyncio.create_task(self.link.run(self._stopping))
        self._hub_task.add_done_callback(self._on_hub_loop_done)
        self._drain_task = asyncio.create_task(self.drain.run(self._stopping))
        self._drain_task.add_done_callback(self._on_drain_loop_done)
        _logger.info("profile acm: định danh sẵn sàng, mã kiểm tra %s, trạng thái %s",
                     identity.check_code, self._state)

    async def stop(self) -> None:
        self._stopping.set()
        task, self._task = self._task, None
        nodes_task, self._nodes_task = self._nodes_task, None
        hub_task, self._hub_task = self._hub_task, None
        drain_task, self._drain_task = self._drain_task, None
        # Huỷ TẤT CẢ trước rồi mới chờ: chờ từng cái một cho vòng kia kịp thoát "bình thường" (vì
        # _stopping đã bật) và bị _on_*_loop_done log lỗi giả. Vòng xả dừng TRƯỚC khi hub bị ngắt.
        pending = [t for t in (task, nodes_task, hub_task, drain_task) if t is not None]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if self._down is not None:
            await self._down.stop()       # lệnh ghi đang chạy/chờ bị huỷ TRƯỚC khi hub ngắt
        await self.link.stop()            # đẩy `_state offline` rồi ngắt hub (êm, chặn vài giây ở luồng phụ)
        self.nodes.flush()                # node/kênh vừa thấy, chưa kịp ghi
        client, self.client = self.client, None
        if client is None:
            return
        try:
            await client.aclose()
        except Exception:                                            # noqa: BLE001
            _logger.exception("profile acm: lỗi khi đóng client")

    def _on_loop_done(self, task: "asyncio.Task") -> None:
        """Vòng đăng ký tự kết thúc (không phải do stop()) = lỗi lập trình: báo to, không im lặng."""
        if task.cancelled():
            return
        exc = task.exception()
        _logger.error("profile acm: vòng đăng ký đã dừng bất thường%s",
                      (": %s" % type(exc).__name__) if exc is not None else "")

    def _on_nodes_loop_done(self, task: "asyncio.Task") -> None:
        if task.cancelled():
            return
        exc = task.exception()
        _logger.error("profile acm: vòng announce node đã dừng bất thường%s",
                      (": %s" % type(exc).__name__) if exc is not None else "")

    def _on_hub_loop_done(self, task: "asyncio.Task") -> None:
        if task.cancelled():
            return
        exc = task.exception()
        _logger.error("profile acm: vòng kết nối hub đã dừng bất thường%s",
                      (": %s" % type(exc).__name__) if exc is not None else "")

    def _on_drain_loop_done(self, task: "asyncio.Task") -> None:
        if task.cancelled():
            return
        exc = task.exception()
        _logger.error("profile acm: vòng xả outbox đã dừng bất thường%s",
                      (": %s" % type(exc).__name__) if exc is not None else "")

    def drain_view(self) -> dict:
        """Trạng thái xả outbox cho /ops: lô đang bay, tổng đã gửi/lọc, số lần ép nối lại, lỗi ngắn."""
        return self.drain.view()

    def hub_view(self) -> dict:
        """Trạng thái kết nối hub cho /ops: off|connecting|connected|refused|error (+ lỗi ngắn, số lần
        nối lại, host, số node đã báo diện). KHÔNG có khóa/URL đầy đủ."""
        return self.link.view()

    # ------------------------------------------------------------------
    # đọc trạng thái
    # ------------------------------------------------------------------
    @property
    def state(self) -> str:
        if self._task is not None and self._task.done():
            return "stopped"
        return self._phase or self._state

    @property
    def hub_url(self) -> str:
        """URL hub (wss) CHỈ khi đang active - rỗng ở mọi trạng thái khác (rejected/revoked
        = bước 12 phải dừng client hub)."""
        return self._hub_url if self._state == STATE_ACTIVE else ""

    def status(self) -> dict:
        """Chỉ số đếm/trạng thái (không khóa, URL, mã kiểm tra hay nội dung lỗi) - /healthz
        công khai."""
        if self._init_failed:
            return {"state": "error"}
        if not settings.acm_url:
            return {"state": "disabled"}
        if self._task is None:
            return {"state": "configured"}
        # Chỉ số đếm + trạng thái thô của hub (đủ cho giám sát từ xa): không khóa, URL, host, mã kiểm tra
        # hay chuỗi lỗi (có thể chứa nội dung từ mạng).
        hub, drain = self.link.view(), self.drain.view()
        try:
            outbox = self.store.acm_outbox_stats()
        except Exception:                                            # noqa: BLE001
            # Lỗi SQLite không được làm /healthz trả 500 (HEALTHCHECK của Docker): thiếu số đếm thôi.
            now = time.monotonic()
            if self._stats_warned_at is None or now - self._stats_warned_at >= 60.0:
                # /healthz công khai: tối đa một traceback mỗi 60 s, kẻ gọi không nhân được log.
                self._stats_warned_at = now
                _logger.warning("profile acm: /healthz không đọc được thống kê outbox", exc_info=True)
            outbox = {"rows": None, "dropped": None}
        return {"state": "configured", "enrol": self.state, "hub": hub["state"],
                "hub_reconnects": hub["reconnects"], "nodes": hub["nodes"],
                "outbox_rows": outbox["rows"], "outbox_dropped": outbox["dropped"],
                "sent_rows": drain["sent_rows"], "forced_reconnects": drain["forced_reconnects"],
                "replayed_rows": drain["replayed_rows"]}

    def view(self) -> dict:
        """Cho /setup và /ops (đều sau cổng EDGE_SETUP_TOKEN): mã kiểm tra để admin Odoo đối
        chiếu khi duyệt. KHÓA không bao giờ nằm ở đây. `name`/`note` do Odoo/admin đặt -> người
        gọi phải escape khi hiển thị."""
        if self._init_failed:
            state = "error"
        elif self.identity is None:
            state = "disabled"
        else:
            state = self.state
        wait = max(0.0, self._next_attempt_ts - self._clock()) if self._task is not None else 0.0
        return {
            "state": state,
            "check_code": self.identity.check_code if self.identity is not None else "",
            "code": self._code,
            "name": self._name,
            "note": self._note,
            "error": self._error,
            "next_attempt_s": int(wait),
        }

    # ------------------------------------------------------------------
    # vòng lặp
    # ------------------------------------------------------------------
    async def _enrol_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                delay = await self.step()
            except asyncio.CancelledError:
                raise
            except Exception as e:                                   # noqa: BLE001
                # Lưới cuối: lỗi bất ngờ không được giết vòng đăng ký âm thầm. Chỉ log TÊN lớp
                # (str(e) có thể chứa đường dẫn/URL proxy).
                self._set_error("internal: %s" % type(e).__name__)
                delay = LOOP_ERROR_SLEEP_S
            await self._wait(delay)

    async def _wait(self, delay: float) -> None:
        delay = _sane_delay(delay)       # step() trả <= 0 không được làm vòng quay vòng
        self._next_attempt_ts = self._clock() + delay
        await self._nap(delay)

    async def _nap(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stopping.wait(), timeout=_sane_delay(delay))
        except asyncio.TimeoutError:
            pass

    # ------------------------------------------------------------------
    # announce node (POST /pcm/v2/edge/nodes) - chỉ khi edge active
    # ------------------------------------------------------------------
    async def _announce_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                delay = await self.announce_step()
            except asyncio.CancelledError:
                raise
            except Exception as e:                                   # noqa: BLE001
                name = type(e).__name__
                if name not in self._ann_exc_logged:      # traceback MỘT lần cho mỗi loại lỗi
                    self._ann_exc_logged.add(name)
                    _logger.exception("profile acm: lỗi bất ngờ ở vòng announce node")
                self._set_ann_error("internal: %s" % name)
                delay = LOOP_ERROR_SLEEP_S
            await self._nap(delay)

    async def announce_step(self) -> float:
        """Một lần lặp của vòng announce; trả số giây phải ngủ trước lần sau."""
        client, identity = self.client, self.identity
        if client is None or identity is None:
            return LOOP_ERROR_SLEEP_S
        if self._ann_unsupported:
            return ANNOUNCE_STOPPED_S
        if self._state != STATE_ACTIVE:
            self.nodes.flush()            # node/kênh mới vẫn được ghi bền khi chưa active
            return ANNOUNCE_CHECK_S
        prepared = self.nodes.prepare()
        if prepared is None:
            self._set_ann_error("nodes: not ready")
            return LOOP_ERROR_SLEEP_S
        if not prepared.entries:
            return ANNOUNCE_CHECK_S       # không có node thì không gửi: Odoo sẽ coi mọi node là "missing"
        now = self._clock()
        if prepared.digest == self._ann_digest and 0 <= now - self._ann_last_ok_ts < ANNOUNCE_RESEND_S:
            return ANNOUNCE_CHECK_S
        return await self._announce(client, identity, prepared, now)

    async def _announce(self, client: AcmClient, identity: AcmIdentity, prepared: Announce,
                        now: float) -> float:
        """Gửi theo lô ANNOUNCE_BATCH (20) node, MỖI lô kèm đủ `serials[]`. Chỉ khi cả danh sách thành công
        mới ghi digest (lỗi giữa chừng -> lần sau gửi lại cả danh sách; Odoo idempotent)."""
        answers: dict = {}
        entries = prepared.entries
        for start in range(0, len(entries), ANNOUNCE_BATCH):
            chunk = entries[start:start + ANNOUNCE_BATCH]
            result = await client.nodes(identity, prepared.serials, chunk)
            if result.kind == KIND_OK:
                got = result.data.get("result") if isinstance(result.data, dict) else None
                if isinstance(got, dict):
                    sent = {e["serial"] for e in chunk}
                    answers.update({s: w for s, w in got.items()
                                    if s in sent and isinstance(w, str)})
                    continue
                result = AcmResult(KIND_FAILED, error="bad nodes answer")
            self.nodes.record_answers(answers)
            return self._announce_failed(result)
        self.nodes.record_answers(answers)
        self._ann_digest = prepared.digest
        self._ann_last_ok_ts = now
        self._ann_fails = self._ann_failed_streak = 0
        self._set_ann_error("")
        return ANNOUNCE_CHECK_S

    def _announce_failed(self, result: AcmResult) -> float:
        self._set_ann_error(result.error)
        if result.status_code == 404:
            # Odoo không có route /nodes (bản cũ): dừng, không gọi dồn (kế hoạch: 404 = stop).
            self._ann_unsupported = True
            _logger.warning("profile acm: Odoo không có /pcm/v2/edge/nodes (404) - dừng announce node")
            return ANNOUNCE_STOPPED_S
        if result.kind == KIND_TRANSIENT:
            self._ann_fails = min(self._ann_fails + 1, _COUNTER_MAX)
            base = min(POLL_ERROR_CAP_S, POLL_ERROR_BASE_S * (2.0 ** (self._ann_fails - 1)))
            return max(result.retry_after_s, base * self._rand(*_BACKOFF_JITTER))
        if result.kind == KIND_CONFIG:
            return CONFIG_RECHECK_S
        if result.kind in (KIND_REFUSED, KIND_UNKNOWN):
            # "not active"/"unknown": vòng đăng ký sẽ đổi trạng thái; ở đây chỉ thăm dò chậm.
            return POLL_TERMINAL_S * self._rand(*_POLL_JITTER)
        self._ann_failed_streak = min(self._ann_failed_streak + 1, _COUNTER_MAX)
        base = min(FAILED_CAP_S, FAILED_BASE_S * (2.0 ** (self._ann_failed_streak - 1)))
        return base * self._rand(*_BACKOFF_JITTER)

    def _set_ann_error(self, error: str) -> None:
        if error and error != self._ann_error:
            _logger.warning("profile acm: announce node: %s", error)   # mã ngắn cố định
        self._ann_error = error

    def nodes_view(self) -> dict:
        """Cho /ops (sau cổng setup-auth): node ảo + trạng thái announce. Không có bí mật; tên
        node/kênh đến từ mạng -> người hiển thị phải escape."""
        if self._ann_unsupported:
            state = "unsupported"
        elif self._state != STATE_ACTIVE:
            state = "waiting"
        elif self._ann_error:
            state = "error"
        elif self._ann_last_ok_ts:
            state = "ok"
        else:
            state = "idle"
        view = self.nodes.view()
        view["announce"] = {"state": state, "error": self._ann_error,
                            "last_ok_ts": self._ann_last_ok_ts}
        return view

    async def step(self) -> float:
        """Một lần lặp; trả số giây phải ngủ trước lần sau."""
        client, identity = self.client, self.identity
        if client is None or identity is None:
            return LOOP_ERROR_SLEEP_S
        if not self._registered:
            return await self._register(client, identity)
        return await self._poll(client, identity)

    # ------------------------------------------------------------------
    # đăng ký
    # ------------------------------------------------------------------
    async def _register(self, client: AcmClient, identity: AcmIdentity) -> float:
        now = self._clock()
        if self._next_register_ts - now > _REGISTER_WAIT_MAX_S:
            # Đồng hồ treo tường vừa bị chỉnh LÙI: không được ngủ cả năm (xem _load_state).
            self._next_register_ts = now + _REGISTER_WAIT_MAX_S
        wait = self._next_register_ts - now
        if wait > 0:
            return wait
        # Trần 3 lần/giờ: chỉ giữ các mốc trong cửa sổ (bỏ luôn mốc ở tương lai do đồng hồ lùi).
        recent = sorted(t for t in self._register_times if now - REGISTER_WINDOW_S < t <= now)
        self._register_times = recent
        if len(recent) >= REGISTER_MAX_PER_HOUR:
            # Chờ tới khi mốc thứ (n-3) rời cửa sổ thì còn <= 2 lần trong giờ.
            wait = recent[-REGISTER_MAX_PER_HOUR] + REGISTER_WINDOW_S - now
            if not self._error:                   # không che mất lỗi gốc của lần gọi trước
                self._set_error("register cap reached")
            return min(max(wait, LOOP_MIN_SLEEP_S), _REGISTER_WAIT_MAX_S)
        # Ghi mốc TRƯỚC khi gửi: crash/restart giữa chừng vẫn không đốt thêm lượt của bucket.
        # Không ghi được (đĩa đầy...) -> không gửi (đóng cửa an toàn).
        self._last_register_ts = now
        self._next_register_ts = now + REGISTER_MIN_GAP_S
        self._register_times = recent + [now]
        if not self._persist():
            self._register_times = recent         # không có request nào đi ra: không tính lượt
            self._set_error("state not persisted")
            return REGISTER_MIN_GAP_S
        self._phase = STATE_REGISTERING
        try:
            result = await client.register(identity)
        finally:
            self._phase = ""
        now = self._clock()
        if result.kind == KIND_OK and result.status is not None:
            self._registered = True
            self._register_fails = 0
            self._pending_polls = 0
            self._set_error("")
            self._apply_status(result.status)
            self._persist()
            return self._poll_delay()
        if result.kind == KIND_CONFIG:
            self._next_register_ts = now         # không có request nào đi ra: không phạt
            self._register_times = recent        # ...và không tính vào trần 3 lần/giờ
            self._set_error(result.error)
            self._persist()
            return CONFIG_RECHECK_S
        if result.kind == KIND_REFUSED and result.error == ERR_HUB_URL:
            # Odoo đã DUYỆT edge này (khóa có ở Odoo) nhưng hub URL không dùng được: đăng ký lại
            # vô ích và tốn bucket - chuyển sang thăm dò /status như mọi edge đã đăng ký.
            self._registered = True
            self._state = STATE_ACTIVE
            self._hub_url = ""
            self._register_fails = 0
            self._set_error(result.error)
            self._persist()
            return POLL_TERMINAL_S * self._rand(*_POLL_JITTER)
        self._register_fails = min(self._register_fails + 1, _COUNTER_MAX)
        wait = max(result.retry_after_s, self._register_backoff(self._register_fails))
        self._next_register_ts = now + wait
        self._set_error(result.error)
        self._persist()
        return wait

    def _register_backoff(self, fails: int) -> float:
        base = min(REGISTER_BACKOFF_CAP_S, REGISTER_MIN_GAP_S * (2.0 ** max(fails - 1, 0)))
        return base * self._rand(*_REGISTER_JITTER)

    # ------------------------------------------------------------------
    # thăm dò /status
    # ------------------------------------------------------------------
    async def _poll(self, client: AcmClient, identity: AcmIdentity) -> float:
        result = await client.status(identity)
        if result.kind == KIND_OK and result.status is not None:
            previous = self._state
            self._poll_fails = 0
            self._failed_streak = 0
            self._unknown_streak = 0
            self._set_error("")
            self._apply_status(result.status)
            # Có trần: `2.0 ** n` tràn số ở n = 1024 (~17 giờ chờ duyệt qua đêm).
            self._pending_polls = (min(self._pending_polls + 1, _COUNTER_MAX)
                                   if previous == STATE_PENDING == self._state else 0)
            self._persist()
            return self._poll_delay()
        if result.kind == KIND_UNKNOWN:
            # Odoo không còn biết khóa này (pending bị xóa sau 24 h): đăng ký lại, nhưng vẫn
            # chịu sàn REGISTER_MIN_GAP_S. Unknown LIÊN TIẾP (register ok rồi lại unknown) =
            # Odoo bất thường: lùi mũ thay vì đốt cả bucket 10 lượt/giờ.
            self._registered = False
            self._state = STATE_NEW
            self._code = self._name = self._note = self._hub_url = ""
            self._unknown_streak = min(self._unknown_streak + 1, _COUNTER_MAX)
            self._set_error(result.error)
            if self._unknown_streak >= 2:
                self._next_register_ts = max(
                    self._next_register_ts,
                    self._clock() + self._register_backoff(self._unknown_streak - 1))
            self._persist()
            return 1.0
        if result.kind == KIND_CONFIG:
            self._set_error(result.error)
            return CONFIG_RECHECK_S
        if result.kind == KIND_TRANSIENT:
            self._poll_fails = min(self._poll_fails + 1, _COUNTER_MAX)
            self._set_error(result.error)
            base = min(POLL_ERROR_CAP_S, POLL_ERROR_BASE_S * (2.0 ** (self._poll_fails - 1)))
            return max(result.retry_after_s, base * self._rand(*_BACKOFF_JITTER))
        if result.kind == KIND_REFUSED:
            # Từ chối dứt khoát (kể cả ERR_HUB_URL: edge ĐÃ active nhưng hub URL không dùng
            # được): KHÔNG đăng ký lại - chỉ dừng dùng hub và thăm dò chậm.
            self._set_error(result.error)
            if result.error == ERR_HUB_URL and self._hub_url:
                self._hub_url = ""
                self._persist()
            return POLL_TERMINAL_S * self._rand(*_POLL_JITTER)
        # KIND_FAILED và mọi loại không nhận ra: thường dai dẳng -> lùi dài có trần, không dồn.
        self._failed_streak = min(self._failed_streak + 1, _COUNTER_MAX)
        self._set_error(result.error)
        base = min(FAILED_CAP_S, FAILED_BASE_S * (2.0 ** (self._failed_streak - 1)))
        return base * self._rand(*_BACKOFF_JITTER)

    def _poll_delay(self) -> float:
        if self._state == STATE_PENDING:
            base = min(POLL_CAP_S, POLL_PENDING_START_S * (2.0 ** self._pending_polls))
        elif self._state in (STATE_REJECTED, STATE_REVOKED):
            base = POLL_TERMINAL_S
        else:
            base = POLL_CAP_S
        return base * self._rand(*_POLL_JITTER)

    # ------------------------------------------------------------------
    # trạng thái + ghi bền
    # ------------------------------------------------------------------
    def _apply_status(self, status: AcmStatus) -> None:
        if status.state != self._state:
            _logger.info("profile acm: trạng thái %s -> %s", self._state, status.state)
        self._state = status.state
        self._code = status.code
        self._name = status.name
        self._note = status.note
        self._hub_url = status.hub_url if status.state == STATE_ACTIVE else ""

    def _set_error(self, error: str) -> None:
        if error and error != self._error:
            _logger.warning("profile acm: %s", error)       # mã ngắn cố định, không nội dung Odoo
        self._error = error

    def _snapshot(self) -> dict:
        return {
            "registered": self._registered, "state": self._state, "code": self._code,
            "name": self._name, "note": self._note, "hub_url": self._hub_url,
            "last_register_ts": self._last_register_ts,
            "next_register_ts": self._next_register_ts,
            "register_times": list(self._register_times),
            "register_fails": self._register_fails, "unknown_streak": self._unknown_streak,
        }

    def _persist(self) -> bool:
        snapshot = self._snapshot()
        if snapshot == self._persisted:
            return True                  # không ghi lại khi không đổi (đĩa SD của Raspberry)
        try:
            self.store.kv_set(KV_STATE, snapshot)
        except Exception as e:                                       # noqa: BLE001
            _logger.warning("profile acm: không ghi được trạng thái đăng ký: %s", type(e).__name__)
            return False
        self._persisted = snapshot
        return True

    def _load_state(self) -> None:
        """Đọc lại trạng thái đã lưu; mọi giá trị hỏng/lạ -> mặc định an toàn (chưa đăng ký)."""
        try:
            raw = self.store.kv_get(KV_STATE)
        except Exception as e:                                       # noqa: BLE001
            _logger.warning("profile acm: không đọc được trạng thái đăng ký: %s", type(e).__name__)
            return
        if not isinstance(raw, dict):
            return
        try:
            self._apply_loaded(raw)
        except Exception as e:                                       # noqa: BLE001
            # Hàng kv hỏng/sửa tay (kiểu lạ, số quá lớn...) không được làm sập EdgeAgent.start():
            # về mặc định "chưa đăng ký" (sàn register được tính lại từ 0 - một lần register thừa
            # tối đa, không lặp được vì mốc mới được ghi trước khi gửi).
            _logger.warning("profile acm: trạng thái đăng ký đã lưu không dùng được: %s",
                            type(e).__name__)
            self._registered = False
            self._state = STATE_NEW
            self._code = self._name = self._note = self._hub_url = ""
            self._last_register_ts = self._next_register_ts = 0.0
            self._register_times = []
            self._register_fails = self._unknown_streak = 0
            self._persisted = None

    def _apply_loaded(self, raw: dict) -> None:
        state = raw.get("state")
        registered = (raw.get("registered") is True and isinstance(state, str)
                      and state in _SERVER_STATES)
        now = self._clock()
        self._registered = registered
        self._state = state if registered and isinstance(state, str) else STATE_NEW
        code = raw.get("code")
        self._code = code if registered and isinstance(code, str) and CODE_HINT_RE.fullmatch(code) else ""
        self._name = _clean(raw.get("name")) if registered else ""
        self._note = _clean(raw.get("note")) if registered else ""
        hub = raw.get("hub_url")
        self._hub_url = (normalize_hub_url(hub) if registered and state == STATE_ACTIVE
                         and isinstance(hub, str) else "")
        self._last_register_ts = min(_timestamp(raw.get("last_register_ts")), now)
        # Đồng hồ máy từng nhảy tới tương lai không được khóa edge vô hạn.
        self._next_register_ts = min(_timestamp(raw.get("next_register_ts")),
                                     now + _REGISTER_WAIT_MAX_S)
        marks = raw.get("register_times")
        self._register_times = (
            sorted(t for t in (_timestamp(x) for x in marks[-_REGISTER_TIMES_MAX:])
                   if now - REGISTER_WINDOW_S < t <= now)
            if isinstance(marks, list) else [])
        self._register_fails = _counter(raw.get("register_fails"))
        self._unknown_streak = _counter(raw.get("unknown_streak"))
        self._persisted = self._snapshot()
