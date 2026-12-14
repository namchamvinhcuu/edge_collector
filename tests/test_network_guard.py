# -*- coding: utf-8 -*-
"""Chứng minh fixture autouse `_no_real_network` (tests/conftest.py) thực sự CHẶN và làm test
ĐỎ khi mã sản phẩm chạm mạng - kể cả khi mã đó nuốt AssertionError bằng `except Exception`.

Chạy một pytest con trong tiến trình riêng (thư mục tạm + bản sao conftest.py), vì lỗi ở
teardown của fixture không thể được khẳng định từ BÊN TRONG chính test bị bảo vệ.

Ghi chú: không dùng `python -I` như đề bài ban đầu - chế độ isolated BỎ QUA PYTHONPATH nên
conftest (import edge_collector.config) không import được; thay bằng PYTHONPATH tường minh,
`-p no:cacheprovider`, rootdir = thư mục tạm."""
import asyncio
import os
import socket
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
CONFTEST = Path(__file__).resolve().parent / "conftest.py"
GUARD_MESSAGE = "test opened a real network connection"
TEARDOWN_MESSAGE = "real network used by a test"


def _run_probe(tmp_path, test_body):
    work = tmp_path / "probe"
    work.mkdir()
    (work / "conftest.py").write_text(CONFTEST.read_text(encoding="utf-8"), encoding="utf-8")
    (work / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (work / "test_probe.py").write_text(
        "import asyncio\nimport socket\n\n" + textwrap.dedent(test_body), encoding="utf-8")
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("EDGE_", "PYTEST_", "PYTHONPATH", "PYTHONSTARTUP"))}
    env.update({"PYTHONPATH": str(REPO), "EDGE_STATE_DIR": str(tmp_path / "state"),
                "PYTHONDONTWRITEBYTECODE": "1"})
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
         "--rootdir", str(work), "-c", str(work / "pytest.ini"), str(work / "test_probe.py")],
        cwd=str(work), env=env, capture_output=True, text=True, timeout=90)


def _output(proc):
    return proc.stdout + proc.stderr


_BLOCKED = {
    "getaddrinfo": ("""
        def test_dns_swallowed():
            try:
                socket.getaddrinfo("example.com", 80)
            except Exception:
                pass
        """, "socket.getaddrinfo"),
    "connect": ("""
        def test_connect_swallowed():
            s = socket.socket()
            try:
                s.connect(("192.0.2.1", 9))
            except Exception:
                pass
            finally:
                s.close()
        """, "socket.connect"),
    "connect_ex": ("""
        def test_connect_ex_swallowed():
            s = socket.socket()
            try:
                s.connect_ex(("192.0.2.1", 9))
            except Exception:
                pass
            finally:
                s.close()
        """, "socket.connect_ex"),
    "create_connection": ("""
        def test_create_connection_swallowed():
            try:
                socket.create_connection(("127.0.0.1", 9), timeout=1)
            except Exception:
                pass
        """, "socket.create_connection"),
    "udp_connect": ("""
        def test_udp_connect_swallowed():
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                s.connect(("192.0.2.1", 9))
            except Exception:
                pass
            finally:
                s.close()
        """, "socket.connect"),
}


@pytest.mark.parametrize("name", sorted(_BLOCKED))
def test_guard_fails_the_test_even_when_the_error_is_swallowed(tmp_path, name):
    body, attempt = _BLOCKED[name]

    proc = _run_probe(tmp_path, body)

    out = _output(proc)
    assert proc.returncode != 0, out
    assert TEARDOWN_MESSAGE in out, out
    assert attempt in out, out
    # Test thân vẫn "passed" (nó nuốt lỗi): chính teardown của guard mới làm bộ test đỏ.
    assert "1 passed" in out and "1 error" in out, out


def test_guard_blocks_before_any_packet_and_reports_the_message_when_not_swallowed(tmp_path):
    proc = _run_probe(tmp_path, """
        def test_dns_not_swallowed():
            socket.getaddrinfo("example.com", 80)
        """)

    out = _output(proc)
    assert proc.returncode != 0, out
    assert GUARD_MESSAGE in out, out
    assert "1 failed" in out, out


def test_guard_records_every_attempt(tmp_path):
    proc = _run_probe(tmp_path, """
        def test_two_attempts():
            for _ in range(2):
                try:
                    socket.getaddrinfo("example.com", 80)
                except Exception:
                    pass
            try:
                socket.create_connection(("127.0.0.1", 9))
            except Exception:
                pass
        """)

    out = _output(proc)
    assert proc.returncode != 0, out
    assert "socket.getaddrinfo', 'socket.getaddrinfo', 'socket.create_connection" in out, out


def test_guard_lets_a_clean_test_pass(tmp_path):
    proc = _run_probe(tmp_path, """
        def test_clean():
            assert 1 + 1 == 2
        """)

    out = _output(proc)
    assert proc.returncode == 0, out
    assert "1 passed" in out, out


def test_guard_does_not_block_socketpair_socket_creation_or_asyncio(tmp_path):
    proc = _run_probe(tmp_path, """
        def test_local_only():
            a, b = socket.socketpair()
            a.sendall(b"ping")
            assert b.recv(4) == b"ping"
            a.close()
            b.close()
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.close()

            async def trivial():
                await asyncio.sleep(0)
                return 7

            assert asyncio.run(trivial()) == 7
        """)

    out = _output(proc)
    assert proc.returncode == 0, out
    assert "1 passed" in out, out


# Round 2 (review 7a, hunk E): trên win32 socketpair() là bản Python thuần connect() tới loopback,
# nên CHỈ ở đó loopback tuple (127.0.0.1 / ::1) được qua; mọi nơi khác và mọi địa chỉ khác vẫn
# bị chặn + ghi lại. Mô phỏng win32 bằng cách đổi sys.platform trong chính test của tiến trình con.
_LOOPBACK_SERVER = """
        import sys

        def _server():
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.bind(("127.0.0.1", 0))
            srv.listen(5)
            return srv
        """


def test_guard_on_simulated_win32_lets_loopback_through(tmp_path):
    proc = _run_probe(tmp_path, _LOOPBACK_SERVER + """
        def test_loopback_on_win32():
            srv = _server()
            real = sys.platform
            sys.platform = "win32"
            try:
                c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                c.connect(srv.getsockname())                     # connect thật tới loopback
                d = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                assert d.connect_ex(srv.getsockname()) == 0
                v6 = None
                try:
                    v6 = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
                except OSError:
                    pass
                if v6 is not None:
                    v6.connect_ex(("::1", 9, 0, 0))              # không ném, không bị ghi lại
                    v6.close()
            finally:
                sys.platform = real
            c.close()
            d.close()
            srv.close()
        """)

    out = _output(proc)
    assert proc.returncode == 0, out
    assert "1 passed" in out and "error" not in out, out


@pytest.mark.skipif(sys.platform == "win32",
                    reason="trên Windows thật guard cho loopback đi qua (socketpair)")
@pytest.mark.parametrize("method,attempt", [("connect", "socket.connect"),
                                            ("connect_ex", "socket.connect_ex")])
def test_guard_on_non_windows_blocks_loopback_too(tmp_path, method, attempt):
    proc = _run_probe(tmp_path, _LOOPBACK_SERVER + """
        def test_loopback_on_linux():
            srv = _server()
            assert sys.platform != "win32"
            c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                c.%s(srv.getsockname())
            except Exception:
                pass
            finally:
                c.close()
                srv.close()
        """ % method)

    out = _output(proc)
    assert proc.returncode != 0, out
    assert attempt in out and TEARDOWN_MESSAGE in out, out


@pytest.mark.parametrize("method,attempt", [("connect", "socket.connect"),
                                            ("connect_ex", "socket.connect_ex")])
@pytest.mark.parametrize("address", [
    ("192.0.2.1", 9), ("10.0.0.1", 80), ("8.8.8.8", 53), ("127.0.0.2", 9), ("0.0.0.0", 9),
    ("localhost", 9), ("example.com", 80), ("::2", 9, 0, 0), ("::ffff:127.0.0.1", 9, 0, 0)],
    ids=lambda a: a[0])
def test_guard_on_simulated_win32_still_blocks_non_loopback(tmp_path, method, attempt, address):
    proc = _run_probe(tmp_path, """
        import sys

        def test_non_loopback_on_win32():
            real = sys.platform
            sys.platform = "win32"
            fam = socket.AF_INET6 if ":" in %r[0] else socket.AF_INET
            try:
                s = socket.socket(fam, socket.SOCK_STREAM)
            except OSError:
                sys.platform = real
                raise
            try:
                s.%s(%r)
            except Exception:
                pass
            finally:
                sys.platform = real
                s.close()
        """ % (address, method, address))

    out = _output(proc)
    assert proc.returncode != 0, out
    assert attempt in out and TEARDOWN_MESSAGE in out, out


def test_guard_on_simulated_win32_records_the_blocked_address_but_not_loopback(tmp_path):
    proc = _run_probe(tmp_path, _LOOPBACK_SERVER + """
        def test_mixed():
            srv = _server()
            real = sys.platform
            sys.platform = "win32"
            try:
                a = socket.socket()
                a.connect(srv.getsockname())                     # qua
                b = socket.socket()
                try:
                    b.connect(("192.0.2.1", 9))                  # chặn + ghi
                except Exception:
                    pass
            finally:
                sys.platform = real
            a.close()
            b.close()
            srv.close()
        """)

    out = _output(proc)
    assert proc.returncode != 0, out
    assert "real network used by a test: ['socket.connect']" in out, out


# Cùng khẳng định ngay trong tiến trình này (guard đang bật cho chính test này): các thao tác
# cục bộ không bị coi là chạm mạng - nếu bị, teardown của test này sẽ đỏ.
def test_guard_is_transparent_to_socketpair_in_process():
    a, b = socket.socketpair()
    try:
        a.sendall(b"x")
        assert b.recv(1) == b"x"
    finally:
        a.close()
        b.close()


def test_guard_is_transparent_to_asyncio_run_in_process():
    async def trivial():
        await asyncio.sleep(0)
        return 3

    assert asyncio.run(trivial()) == 3


def test_guard_patches_are_active_for_this_test():
    """Bốn điểm chặn đang được vá (không phải hàm gốc của stdlib)."""
    for obj, name in ((socket.socket, "connect"), (socket.socket, "connect_ex"),
                      (socket, "create_connection"), (socket, "getaddrinfo")):
        assert getattr(obj, name).__qualname__.endswith(("blocked", "guarded")), (obj, name)
