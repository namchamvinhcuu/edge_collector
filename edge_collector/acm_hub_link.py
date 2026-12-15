# -*- coding: utf-8 -*-
"""Giám sát kết nối hub + báo "diện" node lên hub (profile acm, bước 12a).

`HubLink` chạy một vòng asyncio nhịp 1 s:
  * Hub CHỈ tồn tại khi edge `active` và có URL wss hợp lệ (`target_fn`); rời trạng thái đó
    (rejected/revoked, URL đổi) -> dừng êm hub (đẩy `_state offline`, ngắt) rồi, nếu cần, dựng lại.
    Luồng cũ còn kẹt trong handshake thì CHƯA dựng kết nối mới (cùng client id `edge-<code>` sẽ cướp phiên).
  * Khi hub đã kết nối: với mỗi node có serial Odoo và chưa bị thu hồi/từ chối, MỘT lần cho mỗi lần
    kết nối: `_state` (retained `online|offline` theo liveness), `_birth` (retained JSON) và, CHỈ node
    đang `pending`, `_claim` (QoS1, không retain) để Odoo mở yêu cầu duyệt ngay. Sau đó chỉ đẩy lại
    `_state` khi liveness đổi, và node mới xuất hiện. Mọi publish đi qua `AcmHub.publish(dedupe=True)`:
    bản cùng nội dung còn nằm trong hàng đợi paho thì KHÔNG đẩy thêm (nháy kết nối không làm phình hàng
    đợi); `_claim` dùng chung một topic nên khoá chống trùng là topic + serial.
Không chứa khóa hay bí mật dạng rõ ở log/view; `_claim` chỉ mang sha256 của bí mật node.
"""
import asyncio
import logging
import socket
import time
from typing import Callable, Optional

from .acm_hub import (DUP, SENT, AcmHub, birth_payload, claim_payload, node_topic, topics,
                      valid_node_serial, CODE_RE)
from .acm_identity import EDGE_VERSION
from .acm_nodes import BOARD, STATE_PENDING
from .config import settings

_logger = logging.getLogger("edge.acm.hublink")

TICK_S = 1.0
IP_CACHE_S = 60.0
NODES_RETRY_S = 5.0       # hub_nodes() chưa sẵn sàng (prepare lỗi): chờ chừng này rồi mới thử lại
DEAD_COOLDOWN_S = 30.0    # luồng hub chết bất thường: chờ rồi mới dựng lại (không quay vòng)


def local_ip() -> str:
    """IP LAN của edge (best effort, không gửi gói nào: UDP connect chỉ tra bảng định tuyến)."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("192.0.2.1", 9))      # TEST-NET-1: không bao giờ được định tuyến thật
            return sock.getsockname()[0][:45]
    except OSError:
        return ""


class HubLink:
    def __init__(self, target_fn: Callable[[], Optional[tuple]], key_fn: Callable[[], str], nodes,
                 *, hub_factory: Callable[..., AcmHub] = AcmHub,
                 ip_fn: Callable[[], str] = local_ip, clock: Callable[[], float] = time.monotonic):
        """`target_fn()` -> (code, hub_url) khi được phép kết nối, None khi không."""
        self._target_fn = target_fn
        self._key_fn = key_fn
        self.nodes = nodes
        self._hub_factory = hub_factory
        self._ip_fn = ip_fn
        self._clock = clock
        self.liveness = None                  # NodeLiveness của AcmRows (gắn qua attach)
        self.birth_fn: Callable[[str, str], dict] = lambda serial, channel: {}
        self.on_ack: Callable[[int], None] = lambda mid: None    # bước xả outbox gắn vào (acm_drain)
        self.on_down: Callable[[bytes], None] = lambda payload: None   # `_down` (AcmDown, bước 15b)
        self._generation = 0                  # tăng mỗi lần dựng hub: PUBACK của hub cũ bị bỏ
        self.hub: Optional[AcmHub] = None
        self._lingering: Optional[AcmHub] = None    # hub đã yêu cầu dừng nhưng luồng còn kẹt
        self._target: Optional[tuple] = None
        self._presented: set = set()
        self._changes: dict = {}              # acm_serial -> online, chưa giao được (mới nhất thắng)
        self._due = False
        self._restart_after = 0.0             # sau khi hub chết/dựng lỗi: chưa dựng lại trước mốc này
        self._present_after = 0.0             # sau khi prepare() lỗi: chưa báo diện lại trước mốc này
        self.error = ""
        self._ip = ""
        self._ip_at = -IP_CACHE_S
        self._exc_logged: set = set()

    # ------------------------------------------------------------------
    async def run(self, stopping: asyncio.Event) -> None:
        while not stopping.is_set():
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:                                 # noqa: BLE001
                self._log_once(exc, "profile acm: lỗi không lường trước ở vòng hub")
            try:
                await asyncio.wait_for(stopping.wait(), timeout=TICK_S)
            except asyncio.TimeoutError:
                pass

    def _log_once(self, exc: BaseException, message: str) -> None:
        name = type(exc).__name__
        if name not in self._exc_logged:        # traceback MỘT lần mỗi loại lỗi
            self._exc_logged.add(name)
            _logger.error(message, exc_info=exc)

    async def tick(self) -> None:
        now = self._clock()
        hub = self.hub
        if hub is not None and not hub.alive:
            # Luồng mạng chết ngoài ý muốn (status() vẫn có thể báo "connected"): coi như hub đã mất,
            # chờ một lúc rồi dựng lại, không quay vòng mỗi giây.
            _logger.error("profile acm: luồng kết nối hub đã dừng bất thường - dựng lại sau %.0f s",
                          DEAD_COOLDOWN_S)
            await self.stop()
            self.error = "hub thread died"
            self._restart_after = now + DEAD_COOLDOWN_S
            return
        want = self._target_fn()
        if want != self._target:
            # Mất/đổi đích (rejected/revoked, URL đổi): dừng êm cái cũ NGAY, không chờ các cổng bên dưới.
            await self.stop()
            lingering = self._lingering
            if lingering is not None:
                if lingering.alive:
                    self.error = "previous hub connection is still closing"
                    return                    # nhịp sau thử lại (_target đang None != want)
                self._lingering = None
            if want is not None and now < self._restart_after:
                return                        # vừa chết/lỗi dựng: chưa dựng lại (_target vẫn None)
            self._target = want
            if want is not None:
                self._start_hub(*want)
        hub = self.hub
        if hub is None or not hub.connected or now < self._present_after:
            return
        self._present(hub)

    def _offline_all(self, hub: AcmHub, presented: set) -> None:
        """Dừng êm: node ảo không thể báo gì khi edge đã dừng, mà Odoo chỉ đổi `online` của node theo
        `_state` của CHÍNH node (tin `edge_state` chỉ chạm edge) -> báo `offline` (retained) cho mọi node
        TRƯỚC khi hub ngắt; các tin xếp hàng trước `offline` của edge nên đi trước nó. Chỉ khi đang kết
        nối (không thì không có đường nào để báo). Best effort: lỗi chỉ log, không chặn việc dừng.
        Edge chết đột ngột thì không làm được (will chỉ cho phép trên `_state` của edge). Chỉ các node
        ĐÃ báo diện trong kết nối này (không đọc bảng node ở đường dừng: không chạm SQLite/gán serial);
        node chưa báo diện sẽ được kết nối kế tiếp báo lại theo snapshot."""
        if not hub.connected:
            return
        failed = 0
        for serial in sorted(presented):
            if not valid_node_serial(serial):
                continue
            try:
                if not self._publish_state(hub, serial, False):
                    failed += 1                       # FULL/OFFLINE/ERROR: hàng đợi hub đầy hoặc vừa rớt
            except Exception as exc:                                 # noqa: BLE001
                failed += 1                           # một node lỗi không chặn các node sau
                self._log_once(exc, "profile acm: không báo offline được cho node khi dừng")
        if failed:
            _logger.warning("profile acm: %d node chưa báo được offline khi dừng (Odoo sẽ còn hiện "
                            "Online tới lần kết nối sau)", failed)

    async def stop(self) -> None:
        hub, self.hub = self.hub, None
        self._target = None                   # start() sau stop() của AcmUplink phải dựng lại hub
        presented = set(self._presented)
        self._presented.clear()
        self._changes.clear()
        self._due = False
        if hub is not None:
            self._offline_all(hub, presented)
            # Ghi nhận TRƯỚC khi await: nếu task bị huỷ giữa chừng thì hub còn kẹt vẫn được nhớ.
            self._lingering = hub
            stopped = await asyncio.to_thread(hub.stop)     # chặn tới vài giây: không trên vòng asyncio
            if stopped is not False:
                self._lingering = None

    def view(self) -> dict:
        hub = self.hub
        if hub is None:
            return {"state": "off", "error": self.error, "reconnects": 0, "host": "", "nodes": 0}
        status = hub.status()
        return {"state": status["state"], "error": status["error"],
                "reconnects": status["reconnects"], "host": status["host"],
                "nodes": len(self._presented)}

    # ------------------------------------------------------------------
    def _start_hub(self, code: str, url: str) -> None:
        self.error = ""
        if not (isinstance(code, str) and CODE_RE.match(code)):
            self.error = "invalid edge code"
            return
        self._generation += 1
        generation = self._generation
        try:
            hub = self._hub_factory(
                code, self._key_fn(), url, asyncio.get_running_loop(),
                on_connected=self._on_connected, on_disconnected=self._on_disconnected,
                on_ack=lambda mid: self._on_ack(generation, mid),
                on_down=lambda payload: self._on_down(generation, payload),
                max_inflight=max(20, 3 * settings.acm_max_nodes + 20))
            hub.start()
        except ValueError as exc:
            self.error = str(exc)[:100]           # lý do cố định của AcmHub, không chứa khóa
            _logger.warning("profile acm: không dựng được kết nối hub (%s)", self.error)
            return
        except Exception as exc:                                     # noqa: BLE001
            # vd tls_set không nạp được CA hệ thống: chỉ ghi TÊN lớp (message có thể chứa đường dẫn)
            self.error = type(exc).__name__
            self._log_once(exc, "profile acm: không khởi động được kết nối hub")
            self._target = None               # lỗi có thể tạm thời: thử lại, nhưng không quay vòng mỗi giây
            self._restart_after = self._clock() + DEAD_COOLDOWN_S
            return
        self.hub = hub
        _logger.info("profile acm: kết nối hub %s", url.split("://", 1)[-1].split("/", 1)[0])

    def _on_connected(self) -> None:
        self._due = True

    def _on_disconnected(self) -> None:
        self._presented.clear()

    def _on_ack(self, generation: int, mid: int) -> None:
        """PUBACK của hub: chỉ hub HIỆN TẠI được tính (mid của một client cũ có thể trùng mid hiện tại)."""
        if generation == self._generation and self.hub is not None:
            self.on_ack(mid)

    def _on_down(self, generation: int, payload: bytes) -> None:
        """Tin `_down` của hub: chỉ hub HIỆN TẠI được tính (một hub đã dừng không được ra lệnh nữa).
        Lỗi của bên xử lý không bao giờ lan ra vòng asyncio: log rồi bỏ tin đó."""
        if generation != self._generation or self.hub is None:
            return
        try:
            self.on_down(payload)
        except Exception:                                            # noqa: BLE001
            _logger.exception("profile acm: lỗi khi xử lý tin _down")

    def _current_ip(self) -> str:
        now = self._clock()
        if now - self._ip_at >= IP_CACHE_S:
            self._ip, self._ip_at = self._ip_fn(), now
        return self._ip

    def _present(self, hub: AcmHub) -> None:
        liveness = self.liveness
        snapshot = liveness.snapshot() if liveness is not None else {}
        if liveness is not None:
            self._changes.update(dict(liveness.drain_changes()))   # giữ tới khi giao được
        if self._due:
            self._due = False
            self._presented.clear()
        nodes = self.nodes.hub_nodes()
        if nodes is None:                     # prepare() lỗi (đã log): đừng gọi lại mỗi giây
            self._present_after = self._clock() + NODES_RETRY_S
            return
        for node in nodes:
            serial = node["acm_serial"]
            if not valid_node_serial(serial):
                continue
            if serial not in self._presented:
                try:
                    ok = self._announce_node(hub, node, snapshot.get(serial, False))
                except Exception as exc:                             # noqa: BLE001
                    # một node hỏng (vd `config` không serialize được) không được chặn các node sau
                    self._log_once(exc, "profile acm: không báo diện được node trên hub")
                    continue
                if not ok:
                    return                    # hub bận/ngắt: thử lại nhịp sau
                self._presented.add(serial)
                self._changes.pop(serial, None)       # snapshot đã phản ánh trạng thái mới nhất
            elif serial in self._changes:
                if not self._publish_state(hub, serial, self._changes[serial]):
                    self._presented.discard(serial)   # nhịp sau báo lại cả bộ theo snapshot
                    return
                del self._changes[serial]

    def _publish_state(self, hub: AcmHub, serial: str, online: bool) -> bool:
        status, _ = hub.publish(node_topic(hub.code, serial, "_state"),
                                b"online" if online else b"offline", retain=True, dedupe=True)
        return status in (SENT, DUP)

    def _announce_node(self, hub: AcmHub, node: dict, online: bool) -> bool:
        serial = node["acm_serial"]
        if not self._publish_state(hub, serial, online):
            return False
        birth = birth_payload(EDGE_VERSION, BOARD, self._current_ip(),
                              self.birth_fn(node["serial"], node["channel"]))
        status, _ = hub.publish(node_topic(hub.code, serial, "_birth"), birth, retain=True,
                                dedupe=True)
        if status not in (SENT, DUP):
            return False
        if node["state"] == STATE_PENDING:
            claim = claim_payload(serial, node["secret_sha256"], EDGE_VERSION, BOARD,
                                  self._current_ip(), node["name"])
            topic = topics(hub.code)["claim"]
            # `_claim` là MỘT topic chung của mọi node chờ duyệt: khoá chống trùng riêng cho từng node.
            status, _ = hub.publish(topic, claim, retain=False, dedupe=True,
                                    dedupe_key=topic + "\0" + serial)
            if status not in (SENT, DUP):
                return False
        return True
