# -*- coding: utf-8 -*-
"""Lớp kết nối hub MQTT-over-WSS của Odoo V2 (profile acm, bước 12a).

Chỉ lo KẾT NỐI: luồng mạng riêng + reconnect, will, subscribe `_down`, publish có kỷ luật QoS1.
Việc XẢ outbox (một lô `_rec` đang bay, timeout, xoá khi PUBACK) là bước 12b; xử lý `_down` là
bước 14/15 - ở đây `_down` chỉ được subscribe và chuyển cho callback (mặc định bỏ qua).

Vì sao luồng mạng RIÊNG (plan D21, đọc paho-mqtt 1.6.1 `client.py`):
  * paho giữ MỌI tin QoS1 trong `_out_messages` và gửi lại TẤT CẢ sau mỗi lần reconnect (kể cả
    `clean_session=True`); không có API công khai xoá một tin. Vì thế: không bao giờ `publish()` khi
    chưa kết nối, đúng MỘT tin `_rec` đang bay, và một tin `_state`/`_birth`/`_claim` đã nằm trong
    hàng đợi thì KHÔNG đẩy thêm bản thứ hai cùng nội dung.
  * `loop_start()`/`reconnect_on_failure` để paho tự reconnect trên luồng của nó, trong khi asyncio
    gọi `reconnect()`/`disconnect()` = hai luồng cùng ghi trạng thái paho. Ở đây CHỈ luồng mạng này gọi
    `connect()`/`reconnect()`/`loop()`/`disconnect()`; asyncio chỉ `publish()`/`subscribe()` (an toàn
    luồng) và đặt cờ `request_reconnect()`.
  * `on_publish` được paho gọi khi đang giữ `_out_message_mutex`: KHÔNG được giữ khoá riêng quanh
    `client.publish()` (deadlock); ack tới trước khi mid kịp ghi nhận được xử lý bằng `_early_acks`.

Khoá edge là mật khẩu MQTT: chỉ đi qua `username_pw_set`; không bao giờ vào log/status. Chỉ `wss`.
"""
import json
import logging
import random
import re
import select
import ssl
import threading
import time
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt

from .acm_nodes import SERIAL_RE
from .config import normalize_hub_url

_logger = logging.getLogger("edge.acm.hub")

# Mã edge nằm trong client id VÀ trong topic: ký tự ngoài tập này (`/`, `+`, `#`) là chèn topic.
CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
KEEPALIVE_S = 60
LOOP_S = 1.0                  # một nhịp client.loop(): cũng là độ trễ tối đa của cờ dừng/reconnect
BACKOFF_CAP_S = 60.0          # reconnect 1 -> 60 s, gồm cả jitter
BACKOFF_JITTER = (0.8, 1.2)
STABLE_S = 30.0               # kết nối sống >= chừng này thì bộ đếm lỗi về 0
SHUTDOWN_FLUSH_S = 2.0        # chờ PUBACK của `_state offline` khi dừng êm
DOWN_MAX_BYTES = 65536        # `_down` lớn hơn: bỏ (log, chặn tin to bất thường)
DOWN_WARN_EVERY_S = 60.0      # log "bỏ tin _down quá lớn" tối đa chừng này một lần (hub lỗi không làm ngập log)
WS_WRITE_STALL_S = 30.0       # ghi một khung WebSocket không tiến triển byte nào chừng này: coi như mất kết nối
STOP_WRITE_GRACE_S = 1.0      # sau stop(): ghi WebSocket đang dở/đã xếp hàng được chờ chừng này rồi mới huỷ
WS_WRITE_WAIT_S = 0.5         # một lần chờ socket ghi được (cũng là độ trễ tối đa của cờ dừng khi đang ghi)
_EARLY_ACKS_MAX = 256

STATUS_STOPPED = "stopped"
STATUS_CONNECTING = "connecting"
STATUS_CONNECTED = "connected"
STATUS_REFUSED = "refused"
STATUS_ERROR = "error"

# kết quả publish()
SENT, DUP, OFFLINE, FULL, ERROR, BUSY = "sent", "dup", "offline", "full", "error", "busy"


def parse_hub_url(url) -> Optional[tuple]:
    """(host, port, path) của URL wss do Odoo trả, hoặc None (không phải wss hợp lệ)."""
    clean = normalize_hub_url(url)
    if not clean:
        return None
    try:
        parts = urlsplit(clean)
        return parts.hostname, parts.port or 443, parts.path or "/"
    except ValueError:
        return None


def backoff_delay(fails: int, rand: Callable[[float, float], float] = random.uniform) -> float:
    """Chờ trước lần kết nối tiếp theo sau `fails` lần liên tiếp thất bại: 1, 2, 4... -> 60 s, đã gồm
    jitter 0.8..1.2 và không bao giờ quá BACKOFF_CAP_S."""
    base = 2.0 ** min(max(fails, 1) - 1, 10)
    return max(1.0, min(BACKOFF_CAP_S, base * rand(*BACKOFF_JITTER)))


def topics(code: str) -> dict:
    base = "acm/" + code
    return {"state": base + "/_state", "rec": base + "/_rec", "claim": base + "/_claim",
            "down": base + "/_down"}


def node_topic(code: str, serial: str, leaf: str) -> str:
    return "acm/%s/%s/%s" % (code, serial, leaf)


def _text(exc: BaseException) -> str:
    return ("%s: %s" % (type(exc).__name__, exc))[:200]


class AcmHub:
    """Một kết nối hub của một edge `code`. Tạo, `start()`, `stop()`; chạy trong luồng riêng."""

    def __init__(self, code: str, key: str, url: str, loop=None, *,
                 on_connected: Optional[Callable[[], None]] = None,
                 on_disconnected: Optional[Callable[[], None]] = None,
                 on_ack: Optional[Callable[[int], None]] = None,
                 on_down: Optional[Callable[[bytes], None]] = None,
                 max_inflight: int = 0,
                 client_factory: Optional[Callable[..., Any]] = None,
                 rand: Callable[[float, float], float] = random.uniform):
        """`loop`: vòng asyncio nhận các callback (qua call_soon_threadsafe); None = gọi thẳng trên
        luồng mạng (chỉ để test). `max_inflight`: paho `max_inflight_messages_set` (phải lớn hơn số tin
        có thể xếp hàng cùng lúc để không tin nào kẹt sau cửa sổ inflight)."""
        if not (isinstance(code, str) and CODE_RE.match(code)):
            raise ValueError("invalid edge code")
        target = parse_hub_url(url)
        if target is None:
            raise ValueError("hub url is not a valid wss:// url")
        if not (isinstance(key, str) and key):
            raise ValueError("missing edge key")
        self.code = code
        self._host, self._port, self._path = target
        self._key = key
        self._loop = loop
        self._cb_connected, self._cb_disconnected = on_connected, on_disconnected
        self._cb_ack, self._cb_down = on_ack, on_down
        self._topics = topics(code)
        self._rand = rand
        self._max_inflight = max_inflight
        self._client_factory = client_factory
        self._client: Any = None
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._force = threading.Event()
        self._lock = threading.Lock()
        self._copies: dict = {}        # topic -> (mid, payload): bản QoS1 còn trong hàng đợi paho
        self._mid_topic: dict = {}     # mid -> topic, chờ PUBACK
        self._early_acks: set = set()  # PUBACK tới trước khi publish() kịp ghi mid
        self._rec_mid: Optional[int] = None
        self._connected = False
        self._status = STATUS_STOPPED
        self._error = ""
        self._connected_at = 0.0
        self._reconnects = 0
        self._attempted = False
        self._conn_ok = False
        self._epoch = 0                # +1 mỗi lần CONNACK ok: bước xả dùng để chạy lại đồng hồ ack
        self._closing = False          # đang dừng êm: vòng ghi WebSocket không bị cờ dừng huỷ nữa
        self._stop_at = 0.0            # mốc monotonic của stop() gần nhất (0 = cờ dừng bật không qua stop())
        self._down_big_at = float("-inf")   # lần log gần nhất cho `_down` quá lớn

    # ------------------------------------------------------------------
    # vòng đời
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self.alive:
            return
        self._client = self._make_client()
        with self._lock:                      # client mới có hàng đợi RỖNG: bảng theo dõi cũ phải bỏ
            self._copies.clear()
            self._mid_topic.clear()
            self._early_acks.clear()
            self._rec_mid = None
        self._attempted = False               # client mới chưa có host: connect() trước, reconnect() sau
        self._closing = False
        self._stop.clear()
        self._force.clear()
        self._status = STATUS_CONNECTING
        self._thread = threading.Thread(target=self._run, name="acm-hub", daemon=True)
        self._thread.start()

    @property
    def alive(self) -> bool:
        """Luồng mạng còn chạy (kể cả khi đã yêu cầu dừng nhưng đang kẹt trong handshake)."""
        return self._thread is not None and self._thread.is_alive()

    def stop(self, timeout: float = SHUTDOWN_FLUSH_S + 3.0) -> bool:
        """Dừng êm (chặn tới `timeout` giây: gọi từ luồng phụ, không phải vòng asyncio). True = luồng đã
        kết thúc. False = còn kẹt (connect/TLS/WS handshake dùng timeout = keepalive 60 s của paho): người
        gọi KHÔNG được dựng ngay một kết nối mới cùng client id `edge-<code>` (broker sẽ cướp phiên)."""
        self._stop_at = time.monotonic()      # TRƯỚC cờ: luồng mạng thấy cờ thì phải thấy mốc
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout)
            if thread.is_alive():
                _logger.warning("acm hub: luồng mạng chưa dừng sau %.0f s", timeout)
                return False
        self._connected = False
        self._status = STATUS_STOPPED
        return True

    def request_reconnect(self) -> None:
        """Từ bất kỳ luồng nào: luồng mạng sẽ tự reconnect (paho gửi lại CHÍNH tin QoS1 đang giữ)."""
        self._force.set()

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def epoch(self) -> int:
        """Số lần đã kết nối thành công (CONNACK ok). Đổi = vừa nối lại, paho sắp gửi lại tin QoS1 đang giữ."""
        return self._epoch

    @property
    def rec_in_flight(self) -> bool:
        return self._rec_mid is not None

    def status(self) -> dict:
        return {"state": self._status, "error": self._error, "reconnects": self._reconnects,
                "connected_since": self._connected_at if self._connected else 0.0,
                "host": self._host}

    # ------------------------------------------------------------------
    # publish (gọi được từ asyncio; paho.publish an toàn luồng)
    # ------------------------------------------------------------------
    def publish(self, topic: str, payload, *, retain: bool = False, dedupe: bool = False,
                kind: str = "", dedupe_key: Optional[str] = None) -> tuple:
        """-> (trạng thái, mid). Chỉ publish khi ĐÃ kết nối (không thì OFFLINE, không xếp hàng).
        `dedupe`: đã có bản cùng khoá + cùng nội dung chưa được ack -> DUP, không đẩy bản thứ hai.
        Khoá mặc định = topic (đúng cho topic retained: so với bản MỚI NHẤT của topic đó); các tin dùng
        CHUNG một topic nhưng thuộc về nhiều đối tượng (`_claim` của mọi node) phải truyền `dedupe_key` riêng
        (vd topic + serial), nếu không bản của node này đè bản của node kia và mỗi lần nối lại lại phình hàng đợi.
        `kind="rec"`: bản `_rec` duy nhất đang bay (BUSY nếu còn một bản chưa ack).
        FULL = paho từ chối (không xếp hàng gì cả: KHÔNG ghi mid). Mọi mid trả về đã nằm trong hàng đợi
        paho (kể cả khi rớt kết nối ngay lúc gọi: paho vẫn giữ và gửi lại sau) - chờ ack, đừng publish lại."""
        client = self._client
        if not self._connected or client is None:
            return OFFLINE, None
        data = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        if kind == "rec" and self._rec_mid is not None:
            return BUSY, self._rec_mid
        key = topic if dedupe_key is None else dedupe_key
        if dedupe:
            with self._lock:
                cur = self._copies.get(key)
                if cur is not None and cur[1] == data:
                    return DUP, cur[0]
        try:
            info = client.publish(topic, data, qos=1, retain=retain)
        except Exception as exc:                                     # noqa: BLE001
            _logger.warning("acm hub: publish %s lỗi (%s)", topic.rsplit("/", 1)[-1], _text(exc))
            return ERROR, None
        if info.rc == mqtt.MQTT_ERR_QUEUE_SIZE:
            return FULL, None
        mid = info.mid
        with self._lock:
            if mid in self._early_acks:
                self._early_acks.discard(mid)
            else:
                self._mid_topic[mid] = key
                if kind != "rec":
                    self._copies[key] = (mid, data)
                else:
                    self._rec_mid = mid
        return SENT, mid

    # ------------------------------------------------------------------
    # luồng mạng
    # ------------------------------------------------------------------
    def _make_client(self):
        factory = self._client_factory or mqtt.Client
        # reconnect_on_failure=False: CONNACK rc=1 không được kích hoạt "hạ xuống MQTT 3.1 + reconnect()"
        # ngầm của paho trong callback; mọi reconnect do luồng mạng này làm, theo backoff của ta.
        client = factory(client_id="edge-" + self.code, clean_session=True, transport="websockets",
                         reconnect_on_failure=False)
        client.username_pw_set(self.code, self._key)
        if self._client_factory is None:
            client.tls_set()                     # CA hệ thống + kiểm tra hostname; KHÔNG có đường insecure
        client.ws_set_options(path=self._path)
        client.will_set(self._topics["state"], b"offline", qos=1, retain=True)
        if self._max_inflight > 0:
            client.max_inflight_messages_set(self._max_inflight)
            # Trần hàng đợi paho (mặc định VÔ HẠN): hub giữ TCP mà không PUBACK thì hàng đợi không phình
            # mãi; quá trần = FULL (publish() không ghi mid, người gọi thử lại sau).
            client.max_queued_messages_set(self._max_inflight + 100)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_publish = self._on_publish
        client.on_message = self._on_message
        return client

    def _run(self) -> None:
        client = self._client
        # Giống loop_start(): đặt luồng chủ sở hữu. Không có nó, paho 1.6.1 để CHÍNH luồng gọi
        # publish()/subscribe()/disconnect() ghi socket (`_packet_queue` -> loop_write) trong khi luồng
        # mạng cũng ghi => khung WebSocket bị mất/nhân đôi (đo được: 2-5 mất, tới 17 nhân đôi / 300 tin).
        # Có nó, mọi luồng khác CHỈ xếp hàng + đánh thức select(); luồng này làm hết I/O.
        client._thread = threading.current_thread()
        fails = 0
        while not self._stop.is_set():
            self._status = STATUS_CONNECTING
            self._conn_ok = False
            try:
                if not self._attempted:
                    self._attempted = True            # connect() đặt host trước khi mở socket
                    client.connect(self._host, self._port, KEEPALIVE_S)
                else:
                    client.reconnect()
            except Exception as exc:                                 # noqa: BLE001
                # OSError (kể cả ssl.SSLError/timeout), WebsocketConnectionError (ValueError)...
                fails += 1
                self._fail(STATUS_ERROR, _text(exc), fails)
                continue
            self._complete_ws_writes(client)
            began = time.monotonic()
            reason = self._serve(client)
            if self._stop.is_set():
                break                         # _graceful_close cần `_connected` còn nguyên để đẩy `offline`
            self._set_connected(False)
            # "Ổn định" tính theo CHÍNH kết nối này (đã có CONNACK ok), không phải "từng kết nối".
            fails = 0 if (self._conn_ok and time.monotonic() - began >= STABLE_S) else fails + 1
            self._fail(STATUS_ERROR if reason != "refused" else STATUS_REFUSED, self._error or reason, fails)
        self._graceful_close(client)
        self._status = STATUS_STOPPED

    def _complete_ws_writes(self, client) -> None:
        """paho 1.6.1 `WebsocketWrapper._send_impl` trả 0 khi socket chỉ nhận một phần khung; `_packet_write`
        đã lấy gói ra khỏi hàng đợi nên phần đuôi nằm lại trong `_sendbuffer` và gói tiếp theo bị bỏ: một tin
        lớn hơn bộ đệm gửi của kernel (lô `_rec` ~400 KB) không bao giờ tới nơi, và nối lại gửi lại đúng khung
        đó nên cũng không chữa được (đo ở bước 12b). Thay bằng bản ghi CHO ĐỦ khung trên luồng mạng (luồng
        duy nhất ghi socket, xem `client._thread`): lặp send + chờ ghi được; dừng khi có cờ dừng; không
        nhúc nhích byte nào quá WS_WRITE_STALL_S thì ném ConnectionError (paho coi là mất kết nối).
        Lưu ý TLS: `SSLSocket.send` chỉ trả WantWrite hoặc ĐỦ độ dài (không bao giờ một phần), nên trên wss
        "không tiến triển" thực chất là giới hạn thời gian cho CẢ khung (đo ở review 12b: 30 s dù server
        vẫn đọc đều). Uplink cần >= ~16 KB/s cho lô 400 KB (cùng ngưỡng với timeout ack của bước xả).
        Không phải WebsocketWrapper (client giả, transport khác) -> không làm gì."""
        sock = getattr(client, "_sock", None)
        if sock is None or not (hasattr(sock, "_sendbuffer") and hasattr(sock, "_create_frame")
                                and hasattr(sock, "_socket")):
            return
        stop = self._stop

        def send_impl(data):
            if len(sock._sendbuffer) == 0:
                frame = sock._create_frame(sock.OPCODE_BINARY, bytearray(data))
                sock._sendbuffer.extend(frame)
                sock._requested_size = len(data)
            progressed = time.monotonic()
            while sock._sendbuffer:
                closing = self._closing        # dừng êm đang đẩy `offline`: vẫn phải ghi, nhưng chờ ngắn
                if (stop.is_set() and not closing
                        and time.monotonic() - self._stop_at > STOP_WRITE_GRACE_S):
                    # Ân hạn ngắn sau stop(): các gói đã xếp hàng TRƯỚC khi dừng (`offline` của node, rồi
                    # của edge) kịp ghi; luồng mạng chưa tới _graceful_close nên `_closing` chưa bật, và huỷ
                    # ngay sẽ bỏ cả chúng (đo ở F5: trên wss mất cả `offline` của edge, chỉ còn will).
                    raise ConnectionAbortedError("hub stopping")
                want_read = False
                try:
                    sent = sock._socket.send(sock._sendbuffer)
                except ssl.SSLWantReadError:
                    sent, want_read = 0, True
                except (BlockingIOError, ssl.SSLWantWriteError):
                    sent = 0
                if sent > 0:
                    sock._sendbuffer = sock._sendbuffer[sent:]
                    progressed = time.monotonic()
                    continue
                if time.monotonic() - progressed > (SHUTDOWN_FLUSH_S if closing else WS_WRITE_STALL_S):
                    raise ConnectionError("websocket write stalled")
                waiting = [sock._socket] if want_read else []
                writing = [] if want_read else [sock._socket]
                select.select(waiting, writing, [], WS_WRITE_WAIT_S)
            return sock._requested_size

        sock._send_impl = send_impl

    def _serve(self, client) -> str:
        """Chạy loop() tới khi lỗi/cờ. Trả lý do thoát ("forced", "refused", "lost")."""
        while not self._stop.is_set():
            if self._force.is_set():
                self._force.clear()
                self._error = "forced reconnect"
                return "forced"
            try:
                rc = client.loop(LOOP_S)
            except Exception as exc:                                 # noqa: BLE001
                self._error = _text(exc)
                return "lost"
            if rc != mqtt.MQTT_ERR_SUCCESS:
                if rc == mqtt.MQTT_ERR_CONN_REFUSED:
                    return "refused"          # _on_connect đã ghi mã
                self._error = "connection lost (rc=%s)" % rc
                return "lost"
        return "stop"

    def _fail(self, status: str, error: str, fails: int) -> None:
        self._status, self._error = status, error
        self._reconnects += 1
        delay = backoff_delay(fails, self._rand)
        _logger.warning("acm hub: %s - thử lại sau %.0f s (lần %d)", error, delay, fails)
        # Event.wait: cờ dừng có hiệu lực ngay; forced trong lúc backoff: bỏ (đang chờ kết nối lại rồi).
        self._stop.wait(delay)
        self._force.clear()

    def _graceful_close(self, client) -> None:
        """Dừng êm: `offline` retained TRƯỚC khi ngắt (disconnect() sạch bỏ will -> không ai báo offline)."""
        self._closing = True
        send_disconnect = True
        drop_socket = False                  # đóng socket KHÔNG DISCONNECT -> broker phát will `offline`
        try:
            if self._connected:
                info = client.publish(self._topics["state"], b"offline", qos=1, retain=True)
                if info.rc == mqtt.MQTT_ERR_SUCCESS:
                    deadline = time.monotonic() + SHUTDOWN_FLUSH_S
                    while time.monotonic() < deadline and not info.is_published():
                        if client.loop(0.2) != mqtt.MQTT_ERR_SUCCESS:
                            break
                else:
                    # Hàng đợi đầy (hub giữ TCP mà không ack): `offline` KHÔNG được xếp hàng, và một
                    # DISCONNECT sạch sẽ bỏ will -> `_state` retained kẹt ở `online` mãi mãi.
                    drop_socket = True
            elif getattr(client, "socket", None) is not None and client.socket() is not None:
                # Rớt kết nối/reconnect cưỡng bức nhưng socket cũ còn mở (paho chỉ đóng nó ở reconnect()
                # kế): cùng lý do, không DISCONNECT sạch.
                drop_socket = True
        except Exception as exc:                                     # noqa: BLE001
            _logger.warning("acm hub: đẩy offline khi dừng lỗi (%s)", _text(exc))
            drop_socket = self._connected      # `offline` chưa chắc đã xếp hàng: để broker phát will
        finally:
            if drop_socket and hasattr(client, "_sock_close"):
                try:
                    client._sock_close()
                    send_disconnect = False
                except Exception as exc:                             # noqa: BLE001
                    _logger.warning("acm hub: đóng socket lỗi (%s)", _text(exc))
            # disconnect() luôn được thử (kể cả khi publish/chờ ở trên lỗi): socket không được bỏ mở
            if send_disconnect:
                try:
                    client.disconnect()
                    client.loop(0.2)
                except Exception as exc:                             # noqa: BLE001
                    _logger.warning("acm hub: đóng kết nối lỗi (%s)", _text(exc))
        self._connected = False

    # ------------------------------------------------------------------
    # callback của paho (chạy trên luồng mạng)
    # ------------------------------------------------------------------
    def _post(self, fn: Optional[Callable], *args) -> None:
        if fn is None:
            return
        if self._loop is None:
            fn(*args)
            return
        try:
            self._loop.call_soon_threadsafe(fn, *args)
        except RuntimeError:                  # vòng asyncio đã đóng (đang tắt)
            pass

    def _set_connected(self, value: bool) -> None:
        was, self._connected = self._connected, value
        if value:
            self._connected_at = time.time()
        if was and not value:
            self._post(self._cb_disconnected)

    def _on_connect(self, client, userdata, flags, rc) -> None:
        if rc != 0:
            self._status, self._error = STATUS_REFUSED, "refused (rc=%s)" % rc
            _logger.warning("acm hub: hub từ chối kết nối (rc=%s)", rc)
            return
        self._error = ""
        self._status = STATUS_CONNECTED
        self._conn_ok = True
        self._epoch += 1
        self._set_connected(True)
        try:
            client.subscribe(self._topics["down"], 1)         # clean_session: phải subscribe lại mỗi lần
        except Exception as exc:                                     # noqa: BLE001
            _logger.warning("acm hub: subscribe _down lỗi (%s)", _text(exc))
        self.publish(self._topics["state"], b"online", retain=True, dedupe=True)
        self._post(self._cb_connected)

    def _on_disconnect(self, client, userdata, rc) -> None:
        self._set_connected(False)

    def _on_publish(self, client, userdata, mid) -> None:
        with self._lock:
            topic = self._mid_topic.pop(mid, None)
            if topic is None:
                if len(self._early_acks) >= _EARLY_ACKS_MAX:
                    self._early_acks.clear()
                self._early_acks.add(mid)
            else:
                cur = self._copies.get(topic)
                if cur is not None and cur[0] == mid:
                    del self._copies[topic]
            if mid == self._rec_mid:
                self._rec_mid = None
        self._post(self._cb_ack, mid)

    def _on_message(self, client, userdata, msg) -> None:
        if msg.topic != self._topics["down"]:
            return
        if getattr(msg, "retain", False):
            # Odoo gửi `_down` không retain (pcm_edge.py `retain=False`). Một tin retained (tay/đổi phía
            # Odoo) sẽ bắn lại ở MỌI lần kết nối - nguy hiểm với lệnh ghi: bỏ, không giao.
            _logger.warning("acm hub: bỏ một tin _down retained (%d byte)", len(msg.payload))
            return
        if len(msg.payload) > DOWN_MAX_BYTES:
            now = time.monotonic()
            if now - self._down_big_at >= DOWN_WARN_EVERY_S:
                self._down_big_at = now
                _logger.warning("acm hub: bỏ một tin _down %d byte (trần %d byte)",
                                len(msg.payload), DOWN_MAX_BYTES)
            return
        self._post(self._cb_down, bytes(msg.payload))


# ----------------------------------------------------------------------
# nội dung tin của node (do AcmUplink dựng, kiểm bằng test)
# ----------------------------------------------------------------------
def birth_payload(fw: str, board: str, ip: str, config: dict) -> bytes:
    """`_birth` của node (<= 16 KB; Odoo chỉ đọc fw/board/ip/rssi, `config` để vận hành xem)."""
    body = {"fw": fw, "board": board, "ip": ip, "config": config}
    data = json.dumps(body, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return data if len(data) <= 16384 else json.dumps(
        {"fw": fw, "board": board, "ip": ip, "config": {}}, separators=(",", ":")).encode("utf-8")


def claim_payload(serial: str, secret_sha256: str, fw: str, board: str, ip: str, name: str) -> bytes:
    """`_claim` (QoS1) để Odoo mở yêu cầu duyệt node ngay, không chờ vòng announce kế."""
    return json.dumps({"serial": serial, "secret_sha256": secret_sha256, "fw": fw, "board": board,
                       "ip": ip, "rssi": 0, "name": name},
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def valid_node_serial(serial) -> bool:
    return isinstance(serial, str) and bool(SERIAL_RE.match(serial))
