# -*- coding: utf-8 -*-
"""Cấu hình tiến trình, đọc từ biến môi trường (.env). Không liên quan Odoo config_rev
- đó là cấu hình KÊNH/NGUỒN, tải động bằng odoo_client + manager, không nằm ở đây.
"""
import logging
import math
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import find_dotenv, load_dotenv

# Đường dẫn .env CHIA SẺ với settings_api.py (trang /setup) - phải cùng MỘT cách
# resolve, không để mỗi nơi tự đoán lấy path riêng (sẽ lệch nhau tùy CWD lúc
# start process, vd systemd WorkingDirectory khác lúc chạy `python -m edge_collector`).
# Ưu tiên tìm theo CWD (đúng workflow README: chạy từ thư mục gốc edge_collector/);
# không thấy thì mặc định vào đúng thư mục gốc project (cạnh package này), không
# bao giờ đoán theo call-stack (hành vi ngầm của load_dotenv() không tham số).
DOTENV_PATH = Path(find_dotenv(usecwd=True) or (Path(__file__).resolve().parent.parent / ".env"))

load_dotenv(DOTENV_PATH)


def _int(name, default):
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _float(name, default):
    """Số thực HỮU HẠN và >= 0, ngược lại về default (nan/inf/âm không bao giờ
    thành cấu hình hợp lệ)."""
    try:
        val = float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default
    return val if math.isfinite(val) and val >= 0 else default


def _int_in(name, default, lo, hi):
    """Số nguyên trong [lo, hi], ngược lại (trống/rác/âm/quá lớn) về ĐÚNG default -
    không kẹp về biên: giá trị sai tay trong .env không được tự thành cấu hình khác."""
    val = _int(name, default)
    return val if lo <= val <= hi else default


def _normalize_base_url(raw, scheme: str) -> str:
    """Lõi của normalize_acm_url/normalize_hub_url: đúng `scheme` (không phân biệt
    hoa/thường), có hostname, cổng hợp lệ nếu có, KHÔNG user:password, KHÔNG
    query/fragment, KHÔNG khoảng trắng/ký tự điều khiển/dấu "\\". Trả "" nếu hỏng."""
    if not isinstance(raw, str):
        return ""
    url = raw.strip()
    if not url or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in url):
        return ""
    if "\\" in url:      # httpx/urllib đọc "\" khác nhau (đổi host ngầm) - từ chối hẳn
        return ""
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return ""
    if port == 0 or parts.netloc.endswith(":"):      # cổng 0 / "host:" rỗng
        return ""
    if (parts.scheme.lower() != scheme or not host or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment
            or "?" in url or "#" in url or "@" in parts.netloc):
        return ""
    return scheme + "://" + parts.netloc + parts.path.rstrip("/")


def normalize_acm_url(raw) -> str:
    """URL gốc Odoo V2 đã chuẩn hóa, hoặc "" nếu KHÔNG dùng được (fail-closed).
    Chỉ https: khóa edge đi trong body /register nên chỉ gửi tới một https base rõ
    ràng. Cả /setup lẫn acm_client dùng chung hàm này - .env sửa tay không vượt
    được kiểm tra của form."""
    return _normalize_base_url(raw, "https")


def normalize_hub_url(raw) -> str:
    """URL hub MQTT-over-WebSocket do Odoo trả (mqtt.url) đã chuẩn hóa, hoặc "".
    Chỉ wss: khóa edge là mật khẩu MQTT của hub - ws:// sẽ gửi nó dạng rõ."""
    return _normalize_base_url(raw, "wss")


def _acm_url_from_env() -> str:
    raw = os.environ.get("EDGE_ACM_URL", "")
    url = normalize_acm_url(raw)
    if raw.strip() and not url:
        # KHÔNG in giá trị (có thể chứa user:password); chỉ nói lý do.
        logging.getLogger("edge.config").warning(
            "EDGE_ACM_URL is not a plain https:// URL (host, optional port/path; no "
            "user:password, query or #fragment) - ignored, profile acm will send nothing")
    return url


# Mặc định profile acm (xem Settings.acm_*). Hằng số riêng để reload() dùng lại
# - ô trống/xoá khỏi .env phải về ĐÚNG mặc định, không giữ giá trị cũ.
ACM_CMD_SUPPRESS_S_DEFAULT = 2.0
ACM_REPLAY_WINDOW_S_DEFAULT = 0       # mặc định TẮT: mỗi hàng phát lại làm Odoo ghi một dòng ERROR "already exists"
ACM_MAX_NODES_DEFAULT = 200
ACM_MAX_CHANNELS_DEFAULT = 64
ACM_REPLAY_WINDOW_S_MAX = 86400
ACM_NODES_MAX = 10000
ACM_CHANNELS_MAX = 10000
ACM_OUTBOX_ROWS_MAX = 10 ** 9
# Một hàng `_rec` ~107 byte JSON -> 1.000.000 hàng ~110 MB trên đĩa. Đặt =0 mới là không giới hạn;
# giá trị rác/âm/vượt trần về MẶC ĐỊNH này (hướng an toàn), không về "không giới hạn".
ACM_OUTBOX_MAX_ROWS_DEFAULT = 1_000_000
ACM_NAME_MAX = 64
ACM_CONTACT_MAX = 128
ACM_SERIAL_PREFIX_RE = r"[A-Za-z0-9][A-Za-z0-9._-]{0,15}"   # rỗng cũng hợp lệ (xem settings_api)
UPLINK_PROFILES = ("pcm", "smt", "acm")


def _bool(name, default=False):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Settings:
    main_url: str = os.environ.get("EDGE_MAIN_URL", "http://localhost:8069").rstrip("/")
    edge_code: str = os.environ.get("EDGE_CODE") or ("EDGE-" + uuid.uuid4().hex[:8].upper())
    edge_name: str = os.environ.get("EDGE_NAME", "")
    edge_platform: str = os.environ.get("EDGE_PLATFORM", "other")
    edge_base_url: str = os.environ.get("EDGE_BASE_URL", "")

    listen_host: str = os.environ.get("EDGE_LISTEN_HOST", "0.0.0.0")
    listen_port: int = _int("EDGE_LISTEN_PORT", 8000)
    # IP/CIDR của reverse-proxy/tunnel được TIN để đọc X-Forwarded-Proto/-Host -
    # truyền thẳng cho uvicorn.run(forwarded_allow_ips=...) (xem __main__.py).
    # Mặc định giữ NGUYÊN default của uvicorn ("127.0.0.1,::1" - chỉ trust
    # loopback) để không đổi hành vi các deployment LAN-only đang chạy; chỉ
    # cần đổi khi đặt edge_collector sau 1 reverse-proxy/tunnel TLS-terminating
    # (vd truy cập /setup qua domain public) - xem review 2026-09-17
    # (CSRF false-positive qua tunnel, _is_same_origin() settings_api.py).
    forwarded_allow_ips: str = os.environ.get("EDGE_FORWARDED_ALLOW_IPS", "127.0.0.1,::1")
    # HTTP Basic Auth token cho toàn bộ /setup/* - rỗng = không gate (mặc định,
    # tương thích ngược). Đọc lại mỗi request (settings_api._check_setup_auth)
    # nên là field "hot" thật sự - xem reload() bên dưới. Sinh ra từ finding
    # của python-reviewer 2026-09-17: GET /setup/api_key trả RAW credential
    # (không phải dữ liệu đo như /setup/activity) qua domain có thể public.
    setup_token: str = os.environ.get("EDGE_SETUP_TOKEN", "")
    # Allow-list hostname/IP/CIDR (cách nhau dấu phẩy) cho header Host của
    # /setup* và /ops* (settings_api._check_host). RỖNG = tắt (mặc định, hành
    # vi cũ). Chống DNS-rebinding/định tuyến nhầm, KHÔNG phải ACL. Đọc lại mỗi
    # request -> hot-reload (reload() bên dưới).
    setup_allowed_hosts: str = os.environ.get("EDGE_SETUP_ALLOWED_HOSTS", "")
    # Prefix topic Odoo được phép publish qua /api/publish, cách nhau dấu
    # phẩy. RỖNG = TẮT endpoint (fail-closed): người quản trị site mở từng
    # prefix, workflow Odoo không tự mở rộng được. Đọc mỗi request -> hot-reload.
    publish_topic_allow: str = os.environ.get("EDGE_PUBLISH_TOPIC_ALLOW", "")

    # --- đường gửi lên Odoo (smt_uplink.py) ---------------------------------
    # "pcm" = các vòng /pcm/api/v1/* cho pcm_base (mặc định, hành vi cũ);
    # "smt" = chỉ các vòng /smt/api/v1/* cho coasia_smt_ingest. Task nền tạo
    # một lần lúc start() nên cần restart (RESTART_REQUIRED_KEYS).
    uplink_profile: str = os.environ.get("EDGE_UPLINK_PROFILE", "pcm").strip().lower()
    # Khóa HMAC chiều edge -> Odoo, Odoo sinh ở form smt.edge. Đọc lại mỗi
    # request -> hot-reload. KHÔNG log/echo.
    smt_key: str = os.environ.get("EDGE_SMT_KEY", "")
    # Chỉ cho dev: cho phép EDGE_MAIN_URL http:// ở profile smt. Mặc định từ
    # chối - /config không chống replay và phản hồi không được ký.
    smt_allow_http: bool = _bool("EDGE_SMT_ALLOW_HTTP", False)
    smt_outbox_limit_mb: int = _int("EDGE_SMT_OUTBOX_LIMIT_MB", 2048)
    # Trần số dòng outbox ĐO LƯỜNG (pcm); 0 = không giới hạn (mặc định, hành vi
    # cũ). Vượt trần thì bỏ dòng CŨ NHẤT và đếm vào outbox_dropped - MẤT DỮ LIỆU
    # có chủ đích, chỉ bật khi đĩa edge quan trọng hơn lịch sử offline. Đọc mỗi
    # lần flush -> hot-reload.
    outbox_max_rows: int = max(_int("EDGE_OUTBOX_MAX_ROWS", 0), 0)

    # --- profile "acm": hub V2 của pcm_ppd_pod (acm_uplink.py, sẽ thêm) ------
    # Mặc định TẮT (EDGE_UPLINK_PROFILE=pcm). Bảng hot/restart (plan D20):
    #   restart: EDGE_UPLINK_PROFILE, EDGE_ACM_URL (RESTART_REQUIRED_KEYS, KHÔNG có
    #            trong reload());
    #   hot:     mọi key còn lại - đọc tại lúc dùng, reload() cập nhật tại chỗ.
    # URL gốc của Odoo V2 (/pcm/v2/edge/*). RỖNG = fail-closed: profile acm
    # không gửi một request nào ra ngoài.
    # Đã chuẩn hóa (normalize_acm_url): URL không dùng được -> "" (fail-closed).
    acm_url: str = _acm_url_from_env()
    # Chỉ dùng lúc register; cắt về trần độ dài ở đây vì .env sửa tay không qua /setup.
    acm_name: str = os.environ.get("EDGE_ACM_NAME", "").strip()[:ACM_NAME_MAX]
    acm_contact: str = os.environ.get("EDGE_ACM_CONTACT", "").strip()[:ACM_CONTACT_MAX]
    # File JSON nguồn đo cục bộ (V2 không có config pull). Rỗng = <state_dir>/acm_sources.json,
    # suy ra LÚC DÙNG (không bake ở import: test đặt state_dir sau khi import).
    acm_sources_file: str = os.environ.get("EDGE_ACM_SOURCES_FILE", "").strip()
    # Tiền tố gắn vào MỌI serial edge này announce (serial node là duy nhất toàn
    # hệ thống ở Odoo V2). Bị ĐÓNG BĂNG ở lần announce đầu - sửa sau đó bị bỏ qua
    # kèm cảnh báo (làm ở acm_nodes).
    acm_serial_prefix: str = os.environ.get("EDGE_ACM_SERIAL_PREFIX", "").strip()
    # Công tắc tổng cho lệnh `_down cmd` ghi xuống thiết bị thật. Mặc định TẮT.
    acm_commands: bool = _bool("EDGE_ACM_COMMANDS", False)
    # Cửa sổ chặn lệnh trùng (cùng serial+kênh+giá trị) - V2 `cmd` không có id/ts.
    acm_cmd_suppress_s: float = _float("EDGE_ACM_CMD_SUPPRESS_S", ACM_CMD_SUPPRESS_S_DEFAULT)
    # Gửi lại các batch đã PUBACK trong N giây gần nhất sau mỗi lần reconnect (Odoo dedupe, nhưng
    # log ERROR mỗi hàng trùng); 0 (mặc định) = tắt. Bộ đệm nằm trong RAM (acm_drain.REPLAY_MAX_BYTES).
    acm_replay_window_s: int = _int_in("EDGE_ACM_REPLAY_WINDOW_S", ACM_REPLAY_WINDOW_S_DEFAULT,
                                       0, ACM_REPLAY_WINDOW_S_MAX)
    # Trần số node tự tạo / số kênh mỗi node (cap chống tràn khi node đẩy serial bừa).
    acm_max_nodes: int = _int_in("EDGE_ACM_MAX_NODES", ACM_MAX_NODES_DEFAULT, 1, ACM_NODES_MAX)
    acm_max_channels: int = _int_in("EDGE_ACM_MAX_CHANNELS", ACM_MAX_CHANNELS_DEFAULT,
                                    1, ACM_CHANNELS_MAX)
    # Trần số DÒNG ĐO (readings) của outbox acm; mặc định 1.000.000 (~110 MB), 0 = không giới hạn.
    acm_outbox_max_rows: int = _int_in("EDGE_ACM_OUTBOX_MAX_ROWS", ACM_OUTBOX_MAX_ROWS_DEFAULT,
                                       0, ACM_OUTBOX_ROWS_MAX)

    state_dir: Path = field(default_factory=lambda: Path(os.environ.get("EDGE_STATE_DIR", "./var")))

    # --- bên ĐỌC của đường MQTT (mqtt_consumer.py) -----------------------
    # KHÔNG hot-reload được: paho bind client/phiên lúc start(), đổi các giá
    # trị này sau đó không ai đọc lại — nên chúng nằm trong
    # RESTART_REQUIRED_KEYS bên dưới và KHÔNG có trong Settings.reload().
    mqtt_consumer_enabled: bool = _bool("EDGE_MQTT_CONSUMER", False)
    mqtt_consumer_url: str = os.environ.get("EDGE_MQTT_CONSUMER_URL", "mqtt://127.0.0.1:1883")
    mqtt_consumer_user: str = os.environ.get("EDGE_MQTT_CONSUMER_USER", "")
    mqtt_consumer_pass: str = os.environ.get("EDGE_MQTT_CONSUMER_PASS", "")
    mqtt_consumer_topic: str = os.environ.get("EDGE_MQTT_CONSUMER_TOPIC", "fms/+/meas")
    mqtt_consumer_status_topic: str = os.environ.get(
        "EDGE_MQTT_CONSUMER_STATUS_TOPIC", "fms/+/status")
    # Phiên bền bỉ cần client_id CỐ ĐỊNH và DUY NHẤT — xem chú thích đầu
    # mqtt_consumer.py. Lấy theo edge_code để hai edge cạnh nhau không đá
    # nhau ra khỏi broker.
    mqtt_consumer_client_id: str = os.environ.get("EDGE_MQTT_CONSUMER_CLIENT_ID", "")
    # Mặc định TẮT: ở giai đoạn 2 node gửi CÙNG một số đo bằng cả HTTP lẫn
    # MQTT, bật cái này khi cả hai đang chạy sẽ làm Odoo nhận đôi mỗi mẫu.
    mqtt_consumer_forward: bool = _bool("EDGE_MQTT_CONSUMER_FORWARD", False)

    hello_interval_s: int = _int("EDGE_HELLO_INTERVAL_S", 30)
    heartbeat_interval_s: int = _int("EDGE_HEARTBEAT_INTERVAL_S", 30)
    config_poll_interval_s: int = _int("EDGE_CONFIG_POLL_INTERVAL_S", 30)
    print_poll_interval_s: int = _int("EDGE_PRINT_POLL_INTERVAL_S", 3)
    submit_interval_s: float = float(os.environ.get("EDGE_SUBMIT_INTERVAL_S", "2"))
    config_debounce_s: int = _int("EDGE_CONFIG_DEBOUNCE_S", 10)

    def __post_init__(self):
        self.state_dir = Path(self.state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        if not self.mqtt_consumer_client_id:
            self.mqtt_consumer_client_id = "edge-consumer-%s" % self.edge_code

    @property
    def state_json_path(self) -> Path:
        return self.state_dir / "edge_state.json"

    @property
    def sqlite_path(self) -> Path:
        return self.state_dir / "edge_collector.db"

    def reload(self) -> None:
        """Đọc lại os.environ (gọi SAU load_dotenv(..., override=True)) và
        CẬP NHẬT TẠI CHỖ thuộc tính của CHÍNH object này - odoo_client.py/
        scheduler.py đã `from .config import settings` giữ tham chiếu tới
        object này, gán `settings = Settings()` mới ở đây sẽ KHÔNG được các
        module đó thấy, phải sửa thuộc tính in-place.

        CHỈ reload các field có hiệu lực "hot" thật sự (đã xác nhận đọc
        settings.X tươi mỗi lần gọi/mỗi vòng lặp, không bị "bake" một lần):
        main_url/edge_code/edge_name/edge_platform/edge_base_url (odoo_client.py
        _headers()/hello() đọc lại mỗi call) + 6 interval (scheduler.py đọc
        lại mỗi vòng asyncio.sleep) + setup_token (settings_api._check_setup_auth
        đọc lại mỗi request). KHÔNG dùng cho listen_host/listen_port
        (uvicorn đã bind socket lúc khởi động, đổi vào đây không ai đọc lại),
        state_dir (Store đã mở SQLite cố định lúc EdgeAgent.__init__), và
        forwarded_allow_ips (uvicorn.run() đã đọc giá trị này 1 lần lúc
        khởi động để dựng ProxyHeadersMiddleware - xem __main__.py) -
        4 field này VẪN CẦN restart, xem review 2026-09-17 (tính năng
        hot-reload cho trang /setup).

        AN TOÀN với 7 background task của EdgeAgent (scheduler.py) đang đọc
        settings.X song song vì: (1) toàn bộ gán thuộc tính ở đây KHÔNG có
        `await` nào xen giữa - một khi bắt đầu chạy sẽ chạy hết trong 1 lượt
        của event loop (asyncio single-thread, cooperative), không coroutine
        nào khác (kể cả _hello_loop) có cơ hội xen vào giữa chúng; (2) chỉ 1
        uvicorn worker (xem __main__.py). Nếu SAU NÀY có code đọc settings.X
        từ THREAD RIÊNG (vd run_in_executor) hoặc bật multi-worker, invariant
        này KHÔNG còn đúng - phải thêm lock/đồng bộ thật."""
        self.main_url = os.environ.get("EDGE_MAIN_URL", "http://localhost:8069").rstrip("/")
        self.edge_code = os.environ.get("EDGE_CODE") or self.edge_code
        self.edge_name = os.environ.get("EDGE_NAME", "")
        self.edge_platform = os.environ.get("EDGE_PLATFORM", "other")
        self.edge_base_url = os.environ.get("EDGE_BASE_URL", "")
        self.hello_interval_s = _int("EDGE_HELLO_INTERVAL_S", self.hello_interval_s)
        self.heartbeat_interval_s = _int("EDGE_HEARTBEAT_INTERVAL_S", self.heartbeat_interval_s)
        self.config_poll_interval_s = _int("EDGE_CONFIG_POLL_INTERVAL_S", self.config_poll_interval_s)
        self.print_poll_interval_s = _int("EDGE_PRINT_POLL_INTERVAL_S", self.print_poll_interval_s)
        self.submit_interval_s = float(
            os.environ.get("EDGE_SUBMIT_INTERVAL_S", str(self.submit_interval_s)))
        self.config_debounce_s = _int("EDGE_CONFIG_DEBOUNCE_S", self.config_debounce_s)
        self.setup_token = os.environ.get("EDGE_SETUP_TOKEN", "")
        self.setup_allowed_hosts = os.environ.get("EDGE_SETUP_ALLOWED_HOSTS", "")
        self.publish_topic_allow = os.environ.get("EDGE_PUBLISH_TOPIC_ALLOW", "")
        self.smt_key = os.environ.get("EDGE_SMT_KEY", "")
        self.smt_allow_http = _bool("EDGE_SMT_ALLOW_HTTP", False)
        self.smt_outbox_limit_mb = _int("EDGE_SMT_OUTBOX_LIMIT_MB", self.smt_outbox_limit_mb)
        # Mặc định 0 (KHÔNG phải giá trị cũ): ô trống/xoá khỏi .env = "không giới
        # hạn" phải có hiệu lực ngay, nếu không trần cũ vẫn âm thầm bỏ dữ liệu.
        self.outbox_max_rows = max(_int("EDGE_OUTBOX_MAX_ROWS", 0), 0)
        # profile acm: mọi key HOT trừ EDGE_ACM_URL (restart, không reload ở đây).
        # Ô trống/rác về đúng mặc định AN TOÀN, không giữ giá trị cũ (nhất là
        # acm_outbox_max_rows - cùng quy tắc với outbox_max_rows ở trên).
        self.acm_name = os.environ.get("EDGE_ACM_NAME", "").strip()[:ACM_NAME_MAX]
        self.acm_contact = os.environ.get("EDGE_ACM_CONTACT", "").strip()[:ACM_CONTACT_MAX]
        self.acm_sources_file = os.environ.get("EDGE_ACM_SOURCES_FILE", "").strip()
        self.acm_serial_prefix = os.environ.get("EDGE_ACM_SERIAL_PREFIX", "").strip()
        self.acm_commands = _bool("EDGE_ACM_COMMANDS", False)
        self.acm_cmd_suppress_s = _float("EDGE_ACM_CMD_SUPPRESS_S", ACM_CMD_SUPPRESS_S_DEFAULT)
        self.acm_replay_window_s = _int_in("EDGE_ACM_REPLAY_WINDOW_S",
                                           ACM_REPLAY_WINDOW_S_DEFAULT, 0, ACM_REPLAY_WINDOW_S_MAX)
        self.acm_max_nodes = _int_in("EDGE_ACM_MAX_NODES", ACM_MAX_NODES_DEFAULT, 1, ACM_NODES_MAX)
        self.acm_max_channels = _int_in("EDGE_ACM_MAX_CHANNELS", ACM_MAX_CHANNELS_DEFAULT,
                                        1, ACM_CHANNELS_MAX)
        self.acm_outbox_max_rows = _int_in("EDGE_ACM_OUTBOX_MAX_ROWS", ACM_OUTBOX_MAX_ROWS_DEFAULT,
                                           0, ACM_OUTBOX_ROWS_MAX)


settings = Settings()

# Field .env KHÔNG thể hot-reload (cần restart edge_collector) - dùng ở cả
# settings_api.py (hiện badge/thông báo) lẫn test, tránh 2 nơi liệt kê lệch
# nhau.
RESTART_REQUIRED_KEYS = {"EDGE_LISTEN_HOST", "EDGE_LISTEN_PORT", "EDGE_STATE_DIR",
                          "EDGE_FORWARDED_ALLOW_IPS",
                          "EDGE_MQTT_CONSUMER", "EDGE_MQTT_CONSUMER_URL",
                          "EDGE_MQTT_CONSUMER_USER", "EDGE_MQTT_CONSUMER_PASS",
                          "EDGE_MQTT_CONSUMER_TOPIC", "EDGE_MQTT_CONSUMER_STATUS_TOPIC",
                          "EDGE_MQTT_CONSUMER_CLIENT_ID", "EDGE_MQTT_CONSUMER_FORWARD",
                          "EDGE_UPLINK_PROFILE", "EDGE_ACM_URL"}


def reload_settings(path: Path = DOTENV_PATH) -> None:
    """Gọi sau khi /setup ghi xong .env - nạp lại os.environ TỪ FILE (override=
    True, khác với load_dotenv() lúc khởi động VỐN không để ghi đè biến đã có
    sẵn) rồi cập nhật singleton `settings`. Không tự động áp dụng cho
    RESTART_REQUIRED_KEYS (xem Settings.reload).

    Nhận `path` tường minh (mặc định DOTENV_PATH) thay vì hardcode - test dùng
    file .env riêng trong tmp_path (không phải file thật của project), phải
    truyền đúng path đó vào đây, nếu không reload sẽ đọc NHẦM file thật trên
    đĩa trong lúc test (settings_api._ENV_PATH đã monkeypatch nhưng hàm này
    trước đây không nhận path nên vẫn tự đọc DOTENV_PATH gốc) - xem review
    2026-09-17 (tính năng hot-reload)."""
    load_dotenv(path, override=True)
    settings.reload()
