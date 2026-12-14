# -*- coding: utf-8 -*-
"""Import settings_api.py kéo theo config.py chạy load_dotenv() nạp .env THẬT
của project vào os.environ (xem review 2026-09-17 mục 2 - fix dùng chung
DOTENV_PATH). Các test hiện tại đọc giá trị qua _ENV_PATH/monkeypatch nên
không bị ảnh hưởng, nhưng test SAU NÀY cho config.py/Settings có thể vô tình
đọc nhầm EDGE_* từ .env thật thay vì môi trường sạch nếu không dọn trước."""
import copy
import os
import socket
import sys

import pytest

import edge_collector.config as _config


@pytest.fixture(autouse=True)
def _no_real_network(monkeypatch):
    """Không test nào được mở socket thật tới ngoài hay phân giải DNS (plan acm-edge-upgrade,
    bước 7a: profile acm cầm khóa edge + gọi Odoo thật; một test lỡ chạy với EDGE_ACM_URL thật
    sẽ gửi khóa đi). Vá connect/connect_ex/create_connection/getaddrinfo - KHÔNG vá việc tạo
    socket (asyncio và paho dùng socketpair). Lần chạm nào cũng được ghi lại và làm test ĐỎ ở
    cuối, kể cả khi code sản phẩm nuốt AssertionError bằng `except Exception`. Test nào cần tự
    kiểm soát (vd `no_network` của test_acm_profile.py) vá đè lên fixture này."""
    attempts = []

    def deny(name):
        def blocked(*args, **kwargs):
            attempts.append(name)
            raise AssertionError("test opened a real network connection: %s" % name)
        return blocked

    def deny_connect(name, real):
        # Windows: socket.socketpair() là bản Python thuần, nó connect() tới 127.0.0.1 - mà
        # asyncio dùng để tạo vòng lặp. Chỉ ở đó mới cho loopback đi qua (chưa chạy thử trên
        # Windows - review 7a); các nền tảng khác chặn mọi connect.
        blocked = deny(name)

        def guarded(self, address, *args, **kwargs):
            if (sys.platform == "win32" and isinstance(address, tuple) and address
                    and address[0] in ("127.0.0.1", "::1")):
                return real(self, address, *args, **kwargs)
            return blocked(address)
        return guarded

    monkeypatch.setattr(socket.socket, "connect",
                        deny_connect("socket.connect", socket.socket.connect))
    monkeypatch.setattr(socket.socket, "connect_ex",
                        deny_connect("socket.connect_ex", socket.socket.connect_ex))
    monkeypatch.setattr(socket, "create_connection", deny("socket.create_connection"))
    monkeypatch.setattr(socket, "getaddrinfo", deny("socket.getaddrinfo"))
    yield
    assert attempts == [], "real network used by a test: %s" % attempts


class InertHub:
    """Stand-in for `AcmHub` (plan acm-edge-upgrade, step 12a): never starts a thread nor a paho
    client, so a test that drives `AcmUplink` to `active` with a fake wss:// hub URL cannot reach
    the network. It never connects, so `HubLink` presents nothing through it."""

    def __init__(self, code, key, url, loop=None, **kwargs):
        self.code = code
        self.url = url
        self.started = False
        self.stopped = False

    def start(self):
        self.started = True

    def stop(self, timeout=0.0):
        self.stopped = True
        return True

    @property
    def alive(self):
        """Same contract as AcmHub.alive: a started, not yet stopped hub has a running thread."""
        return self.started and not self.stopped

    @property
    def connected(self):
        return False

    def request_reconnect(self):
        pass

    def status(self):
        return {"state": "connecting", "error": "", "reconnects": 0, "connected_since": 0.0,
                "host": self.url.split("://", 1)[-1].split("/", 1)[0]}

    def publish(self, topic, payload, *, retain=False, dedupe=False, kind="", dedupe_key=None):
        return "offline", None


@pytest.fixture(autouse=True)
def _inert_acm_hub(request, monkeypatch):
    """`HubLink` binds `hub_factory=AcmHub` as a keyword default, so patching the name in
    acm_hub_link would not reach it. Every `HubLink` built without an explicit factory (that is,
    every one built by `AcmUplink`) gets `InertHub` instead of a real paho client. A test that
    wants the production default marks itself `@pytest.mark.real_hub`; tests of the hub itself
    pass their own factory and are not affected."""
    if request.node.get_closest_marker("real_hub"):
        return
    from edge_collector.acm_hub_link import HubLink

    original = HubLink.__init__

    def init(self, *args, **kwargs):
        kwargs.setdefault("hub_factory", InertHub)
        original(self, *args, **kwargs)

    monkeypatch.setattr(HubLink, "__init__", init)


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "real_hub: keep the production AcmHub as HubLink's default factory (no InertHub)")


@pytest.fixture(autouse=True)
def _clean_edge_env(monkeypatch):
    for key in list(os.environ):
        if key.startswith("EDGE_"):
            monkeypatch.delenv(key, raising=False)


@pytest.fixture(autouse=True)
def _restore_settings_singleton():
    """`config.settings` là 1 singleton dùng chung cả tiến trình pytest - tính
    năng hot-reload (config.reload_settings(), gọi từ setup_post) mutate
    THUỘC TÍNH của chính object này, nên 1 test POST /setup thành công sẽ làm
    lệch settings cho MỌI test chạy SAU nó nếu không snapshot/khôi phục - xem
    review 2026-09-17 (tính năng hot-reload)."""
    original = copy.copy(_config.settings.__dict__)
    yield
    _config.settings.__dict__.clear()
    _config.settings.__dict__.update(original)


@pytest.fixture(autouse=True)
def _clear_seen_downlink_sigs():
    """inbound_api._seen_sigs (chống replay chữ ký downlink, task pcm-edge-hmac)
    là dict module-level dùng chung cả tiến trình pytest - 2 test ký cùng
    method/path/body trong cùng 1 giây sẽ ra CÙNG chữ ký, test sau bị 401
    'replay' oan nếu không dọn."""
    import edge_collector.inbound_api as inbound_api
    inbound_api._seen_sigs.clear()
    yield
    inbound_api._seen_sigs.clear()
