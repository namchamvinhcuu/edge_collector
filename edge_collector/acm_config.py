# -*- coding: utf-8 -*-
"""Cấu hình nguồn đo CỤC BỘ cho profile acm (Odoo V2 không có config pull).

Đọc một file JSON do người vận hành viết tay (`EDGE_ACM_SOURCES_FILE`, mặc định
`<settings.state_dir>/acm_sources.json`), kiểm tra, dựng đúng dict `cfg` mà
`SourceManager.apply_config` đã ăn (`sources[]` + `devices[].channels[].source`) rồi gọi nó.

Dạng file (xem docs/acm_sources.example.json):

    {"sources": [{"code": "scale1", "kind": "sim", "serial": "SCALE-01" (tùy chọn, mặc định = code),
                  "poll_ms": 1000, ...khóa riêng của driver (endpoint, points[], auth{}...),
                  "channels": [{"code": "weight", "kind": "measure"}],
                  "remote_write_channels": ["relay1"]}],
     "profiles": [{"code": "...", ...}]}

Quy tắc an toàn (cấu hình này chạy thẳng xuống driver thiết bị thật):
- File sai/hỏng/mất => GIỮ cấu hình đang chạy, log lỗi MỘT lần cho mỗi lần file đổi.
- Số phải hữu hạn (NaN/Infinity bị từ chối ngay lúc parse), khóa JSON trùng bị từ chối.
- serial/code kênh khớp `NAME_RE` (cùng regex Odoo dùng cho hàng dữ liệu), không trùng.
- `config_rev` mỗi nguồn = hash JSON chuẩn hóa => `apply_config` chỉ khởi động lại nguồn nào đổi.
  `remote_write_channels` KHÔNG nằm trong hash: đổi quyền ghi từ xa không được làm nguồn restart.
- Serial trong `devices[]` PHẢI bằng serial mà driver phát ra (`src.serial or src.code`, xem
  manager._build) - nếu lệch thì `_route` không bao giờ khớp.
"""
import asyncio
import hashlib
import json
import logging
import os
import re
import stat
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

from .config import settings

_logger = logging.getLogger("edge.acm_config")

# `\Z` chứ không phải `$`: `$` còn nhận thêm một "\n" ở cuối (cùng lý do acm_client/acm_identity).
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
# `edge`/`http_node` do manager.apply_config bỏ qua; file cục bộ chỉ khai nguồn có driver thật.
SOURCE_KINDS = frozenset({"sim", "modbus_tcp", "modbus_rtu", "opcua", "mqtt", "serial"})
CHANNEL_KINDS = frozenset({"measure", "event", "state", "image", "command"})
TOP_KEYS = frozenset({"sources", "profiles"})
MAX_FILE_BYTES = 1_000_000
MAX_SOURCES = 64
MAX_CHANNELS_PER_SOURCE = 256
MAX_POLL_MS = 86_400_000
POLL_INTERVAL_S = 5.0
PARTIAL_RETRY_S = 30.0
_ERR_MAX = 300


class ConfigError(Exception):
    """Lỗi file cấu hình. Thông điệp do code này soạn (đường dẫn trường + lý do), không chứa
    nội dung file nguyên văn ngoài tên trường/giá trị ngắn bị từ chối."""


def default_path() -> Path:
    """Đường dẫn file, tính LÚC DÙNG (test đổi settings.state_dir sau khi import)."""
    raw = (settings.acm_sources_file or "").strip()
    return Path(raw) if raw else Path(settings.state_dir) / "acm_sources.json"


@dataclass(frozen=True)
class AcmConfig:
    cfg: dict
    rev: str                                  # hash cả file (config_version)
    source_revs: dict                         # code -> config_rev
    remote_write: frozenset = field(default_factory=frozenset)   # {(serial, channel_code)}
    # (serial, channel_code) -> code của nguồn khai báo quyền ghi từ xa (`_down cmd` đối chiếu với
    # driver THẬT SỰ đang phục vụ kênh đó, xem `remote_write_source`).
    remote_sources: dict = field(default_factory=dict)

    @property
    def n_sources(self) -> int:
        return len(self.cfg["sources"])


def _reject_constant(name):
    raise ConfigError("số không hữu hạn (%s) không được phép" % name)


def _parse_float(text):
    # `1e999` KHÔNG đi qua parse_constant: json dùng float() và ra inf lặng lẽ.
    v = float(text)
    if v != v or v in (float("inf"), float("-inf")):
        raise ConfigError("số không hữu hạn (%s) không được phép" % text[:20])
    return v


def _no_dup_pairs(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise ConfigError("khóa JSON bị lặp: %r" % (str(k)[:60],))
        out[k] = v
    return out


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _check_poll(v, where: str) -> None:
    # parse_constant đã chặn NaN/Infinity; số khổng lồ (1e999) thành inf -> bắt ở đây.
    if not _is_num(v) or v != v or v in (float("inf"), float("-inf")) or not (0 < v <= MAX_POLL_MS):
        raise ConfigError("%s phải là số trong (0, %d]" % (where, MAX_POLL_MS))


def _name(v, where: str) -> str:
    if not isinstance(v, str) or not NAME_RE.match(v):
        raise ConfigError("%s phải khớp %s" % (where, NAME_RE.pattern))
    return v


def _canon(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _hash(obj) -> str:
    return hashlib.sha256(_canon(obj).encode("ascii")).hexdigest()[:16]


def parse_sources(text: str) -> AcmConfig:
    """Parse + kiểm tra + dựng cfg. Ném ConfigError (không bao giờ trả cấu hình dở dang)."""
    try:
        raw = json.loads(text, parse_constant=_reject_constant, parse_float=_parse_float,
                         object_pairs_hook=_no_dup_pairs)
    except ConfigError:
        raise
    except RecursionError:
        raise ConfigError("JSON lồng quá sâu")
    except ValueError as e:                       # JSONDecodeError là con của ValueError
        raise ConfigError("JSON không hợp lệ: %s" % str(e)[:120])
    if not isinstance(raw, dict):
        raise ConfigError("gốc file phải là object JSON")
    unknown = sorted(str(k)[:40] for k in raw if k not in TOP_KEYS)
    if unknown:
        raise ConfigError("khóa gốc không hỗ trợ: %s" % ", ".join(unknown[:5]))
    sources_in = raw.get("sources")
    if not isinstance(sources_in, list):
        raise ConfigError("sources phải là danh sách")
    # Rỗng bị TỪ CHỐI: `apply_config` với 0 nguồn dừng MỌI driver, mà `{}` hay file bị cắt cụt do
    # lỗi trình soạn thảo không được phép dừng cả xưởng (dừng chủ ý = tắt profile acm).
    if not sources_in:
        raise ConfigError("sources phải có ít nhất 1 nguồn")
    if len(sources_in) > MAX_SOURCES:
        raise ConfigError("tối đa %d nguồn" % MAX_SOURCES)
    profiles = raw.get("profiles", [])
    if not isinstance(profiles, list) or not all(isinstance(p, dict) and isinstance(p.get("code"), str)
                                                  for p in profiles):
        raise ConfigError("profiles phải là danh sách object có code (chuỗi)")
    profiles_by_code: dict = {}
    for p in profiles:
        if p["code"] in profiles_by_code:
            raise ConfigError("profiles: code %r bị trùng" % p["code"][:60])
        profiles_by_code[p["code"]] = p

    sources, devices = [], []
    codes, serials = set(), set()
    source_revs: dict = {}
    remote: set = set()
    remote_sources: dict = {}
    for i, src in enumerate(sources_in):
        at = "sources[%d]" % i
        if not isinstance(src, dict):
            raise ConfigError("%s phải là object" % at)
        code = _name(src.get("code"), at + ".code")
        at = "sources[%s]" % code
        if code in codes:
            raise ConfigError("%s: code bị trùng" % at)
        codes.add(code)
        kind = src.get("kind")
        # isinstance trước: `list`/`dict` không hashable -> `in frozenset` ném TypeError chứ không
        # phải ConfigError và làm cả edge không khởi động nổi.
        if not isinstance(kind, str) or kind not in SOURCE_KINDS:
            raise ConfigError("%s.kind phải thuộc %s" % (at, "/".join(sorted(SOURCE_KINDS))))
        serial = _name(src["serial"], at + ".serial") if "serial" in src else code
        if serial in serials:
            raise ConfigError("%s: serial %r bị trùng" % (at, serial))
        serials.add(serial)
        if "poll_ms" in src:
            _check_poll(src["poll_ms"], at + ".poll_ms")

        chans_in = src.get("channels")
        if not isinstance(chans_in, list) or not chans_in:
            raise ConfigError("%s.channels phải là danh sách không rỗng" % at)
        if len(chans_in) > MAX_CHANNELS_PER_SOURCE:
            raise ConfigError("%s: tối đa %d kênh" % (at, MAX_CHANNELS_PER_SOURCE))
        chans, ch_codes = [], set()
        for j, ch in enumerate(chans_in):
            cat = "%s.channels[%d]" % (at, j)
            if not isinstance(ch, dict):
                raise ConfigError("%s phải là object" % cat)
            ccode = _name(ch.get("code"), cat + ".code")
            if ccode in ch_codes:
                raise ConfigError("%s: kênh %r bị trùng" % (at, ccode))
            ch_codes.add(ccode)
            if "kind" in ch and (not isinstance(ch["kind"], str) or ch["kind"] not in CHANNEL_KINDS):
                raise ConfigError("%s.kind phải thuộc %s" % (cat, "/".join(sorted(CHANNEL_KINDS))))
            if "poll_ms" in ch:
                _check_poll(ch["poll_ms"], cat + ".poll_ms")
            chans.append(ch)

        rw = src.get("remote_write_channels", [])
        if (not isinstance(rw, list) or not all(isinstance(x, str) for x in rw)
                or len(set(rw)) != len(rw)):
            raise ConfigError("%s.remote_write_channels phải là danh sách chuỗi không trùng" % at)
        for x in rw:
            if x not in ch_codes:
                raise ConfigError("%s.remote_write_channels: %r không phải kênh của nguồn này"
                                  % (at, x[:60]))
            remote.add((serial, x))
            remote_sources[(serial, x)] = code

        # config_rev: hash TOÀN BỘ nguồn (kể cả kênh - đổi kênh cần restart driver), trừ quyền ghi từ xa.
        body = {k: v for k, v in src.items() if k != "remote_write_channels"}
        if kind == "serial":
            # SerialDriver nhận dict profile LÚC dựng (manager._build): đổi nội dung profile phải
            # restart nguồn, và tham chiếu profile không có thì driver không bao giờ lên được.
            profile = profiles_by_code.get(body.get("profile")) if isinstance(body.get("profile"), str) \
                else None
            if profile is None:
                raise ConfigError("%s.profile phải trỏ tới một code trong profiles[]" % at)
            rev = _hash({"src": body, "profile": profile})
        else:
            rev = _hash(body)
        source_revs[code] = rev
        src_cfg = {k: v for k, v in body.items() if k != "channels"}
        src_cfg["config_rev"] = rev
        sources.append(src_cfg)
        devices.append({"serial": serial,
                        "channels": [dict(ch, source=code) for ch in chans]})

    file_rev = _hash({"sources": [dict(s) for s in sources_in], "profiles": profiles})
    cfg = {"config_version": file_rev, "sources": sources, "devices": devices, "profiles": profiles}
    return AcmConfig(cfg=cfg, rev=file_rev, source_revs=source_revs, remote_write=frozenset(remote),
                     remote_sources=remote_sources)


def load_file(path: Path) -> AcmConfig:
    try:
        with open(path, "rb") as f:
            data = f.read(MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        raise
    except OSError as e:
        raise ConfigError("không đọc được file (%s)" % type(e).__name__)
    if len(data) > MAX_FILE_BYTES:
        raise ConfigError("file lớn hơn %d byte" % MAX_FILE_BYTES)
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ConfigError("file không phải UTF-8")
    return parse_sources(text)


class AcmConfigWatcher:
    """Nạp file (lần đầu NGAY trong vòng nền - không chặn boot) rồi poll mtime mỗi 5 s;
    `reload_now()` ép đọc lại (nút trên /ops).

    Trạng thái: idle (chưa nạp xong lần đầu) · ok · partial (đã áp cấu hình nhưng có nguồn chưa
    khởi động được - vd PLC đang tắt; thử lại mỗi PARTIAL_RETRY_S) · missing · error."""

    def __init__(self, manager, path_fn: Callable[[], Path] = default_path,
                 interval: float = POLL_INTERVAL_S, clock: Callable[[], float] = time.time,
                 mono: Callable[[], float] = time.monotonic):
        self.manager = manager
        self._path_fn = path_fn
        self._interval = interval
        self._clock = clock
        self._mono = mono
        self._retry_at = 0.0                     # mốc monotonic được thử lại nguồn chưa lên
        self._lock = asyncio.Lock()
        self._task: Optional[asyncio.Task] = None
        self._stamp = None                       # (mtime_ns, size) lần đọc gần nhất
        self._state = "idle"                     # idle|ok|partial|missing|error
        self._error = ""
        self._last_ok_ts = 0.0
        self._current: Optional[AcmConfig] = None
        self._applying = False                   # `apply_config` đang chạy HOẶC lần áp gần nhất không xong

    # ---- đọc trạng thái ---------------------------------------------------
    @property
    def current(self) -> Optional[AcmConfig]:
        return self._current

    def remote_write_allowed(self, serial: str, channel: str) -> bool:
        cur = self._current
        return cur is not None and (serial, channel) in cur.remote_write

    def remote_write_source(self, serial: str, channel: str) -> Optional[str]:
        """Code nguồn được phép nhận lệnh ghi từ xa vào (serial, channel), hoặc None. FAIL-CLOSED khi
        `apply_config` đang chạy hoặc lần áp gần nhất bị huỷ/lỗi: nó đã đổi route/driver trước khi
        `_current` (danh sách quyền) đổi, nên quyền cũ không được áp lên cấu hình mới (vd vừa bỏ kênh
        khỏi `remote_write_channels`). Mở lại sau lần áp thành công kế tiếp."""
        cur = self._current
        if cur is None or self._applying:
            return None
        return cur.remote_sources.get((serial, channel))

    def status(self) -> dict:
        cur = self._current
        return {"state": self._state, "error": self._error,
                "sources": cur.n_sources if cur else 0,
                "rev": cur.rev if cur else "", "last_ok_ts": self._last_ok_ts}

    # ---- vòng đời -----------------------------------------------------------
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        # Lần nạp đầu nằm TRONG vòng nền: `apply_config` chờ từng driver kết nối (~3 s mỗi PLC treo,
        # tối đa 64 nguồn) và không được chặn boot / HTTP / đăng ký.
        self._task = asyncio.create_task(self._loop())
        self._task.add_done_callback(self._on_done)

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    @staticmethod
    def _on_done(task: "asyncio.Task") -> None:
        if task.cancelled():
            return
        exc = task.exception()
        _logger.error("acm_config: vòng poll file đã dừng bất thường%s",
                      (": %s" % type(exc).__name__) if exc is not None else "")

    async def _loop(self) -> None:
        first = True
        while True:
            try:
                if first:
                    first = False
                    await self.poll_once(force=True)
                else:
                    await asyncio.sleep(self._interval)
                    await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:                                    # noqa: BLE001
                # Lưới cuối: không để lỗi bất ngờ giết vòng poll âm thầm.
                _logger.exception("acm_config: lỗi bất ngờ khi poll file (%s)", type(e).__name__)

    # ---- nạp --------------------------------------------------------------
    async def reload_now(self) -> dict:
        await self.poll_once(force=True)
        return self.status()

    async def poll_once(self, force: bool = False) -> None:
        async with self._lock:
            path = self._path_fn()
            try:
                st = os.stat(path)
            except FileNotFoundError:
                self._set_problem("missing", "file cấu hình chưa có: %s" % path.name, stamp=None)
                return
            except OSError as e:
                self._set_problem("error", "không stat được file (%s)" % type(e).__name__,
                                  stamp=("stat-error", type(e).__name__))
                return
            if not stat.S_ISREG(st.st_mode):
                # FIFO/thiết bị/thư mục: `open()` một FIFO không có bên ghi sẽ chặn MÃI trên vòng
                # asyncio (cả edge đứng); `os.stat` thì không chặn nên chặn được ở đây. Đường dẫn do
                # người vận hành đặt (/setup) và không được kiểm khi lưu.
                self._set_problem("error", "đường dẫn không phải file thường: %s" % path.name,
                                  stamp=("not-regular", stat.S_IFMT(st.st_mode)))
                return
            stamp = (st.st_mtime_ns, st.st_size)
            if not force and stamp == self._stamp:
                # File không đổi nhưng có nguồn chưa lên (PLC tắt / mạng trễ lúc boot): thử lại
                # định kỳ. `apply_config` bỏ qua nguồn đã chạy (cùng config_rev) nên rẻ.
                if (self._state == "partial" and self._current is not None
                        and self._mono() >= self._retry_at):
                    await self._apply(self._current, stamp, path)
                return
            try:
                loaded = load_file(path)
            except FileNotFoundError:                                  # biến mất giữa stat và open
                self._set_problem("missing", "file cấu hình chưa có: %s" % path.name, stamp=None)
                return
            except ConfigError as e:
                self._set_problem("error", str(e), stamp=stamp)
                return
            except Exception as e:                                    # noqa: BLE001
                # Lưới cuối: NỘI DUNG file không bao giờ được làm sập boot hay vòng poll (start()
                # chạy trong vòng nền, nhưng một traceback mỗi 5 s cũng là sai).
                _logger.exception("acm_config: lỗi bất ngờ khi đọc/kiểm tra file")
                self._set_problem("error", "lỗi nội bộ khi đọc file (%s)" % type(e).__name__,
                                  stamp=stamp)
                return
            await self._apply(loaded, stamp, path)

    async def _apply(self, loaded: AcmConfig, stamp, path: Path) -> None:
        # Cờ chỉ hạ khi áp THÀNH CÔNG: `apply_config` bị huỷ/lỗi giữa chừng đã đổi route/driver mà
        # `_current` (danh sách quyền ghi từ xa) vẫn là bản cũ -> quyền ghi từ xa đóng tới lần áp thành
        # công kế tiếp (reviewer 15b, finding 1).
        self._applying = True
        try:
            await self.manager.apply_config(loaded.cfg)
        except Exception as e:                                        # noqa: BLE001
            _logger.exception("acm_config: apply_config lỗi, giữ cấu hình cũ")
            self._set_problem("error", "apply_config lỗi (%s)" % type(e).__name__, stamp=stamp)
            return
        self._stamp = stamp
        self._current = loaded
        self._applying = False
        # `apply_config` nuốt lỗi khởi động từng nguồn (chỉ warning): đối chiếu với driver thật sự
        # đang chạy để không báo "ok" khi nguồn không lên.
        missing = sorted(set(loaded.source_revs) - set(self.manager.running_codes()))
        if missing:
            self._retry_at = self._mono() + PARTIAL_RETRY_S
            self._set_problem("partial", "nguồn chưa khởi động được: %s" % ", ".join(missing),
                              stamp=stamp)
            return
        self._state, self._error = "ok", ""
        self._last_ok_ts = self._clock()
        _logger.info("acm_config: đã nạp %d nguồn từ %s (rev %s)",
                     loaded.n_sources, path.name, loaded.rev)

    def _set_problem(self, state: str, message: str, stamp) -> None:
        """Ghi lỗi, GIỮ `_current`. Log đúng một lần cho mỗi (trạng thái, thông điệp) mới."""
        message = message[:_ERR_MAX]
        changed = (state, message) != (self._state, self._error)
        self._state, self._error = state, message
        self._stamp = stamp
        if changed:
            if state == "partial":
                _logger.warning("acm_config: %s - thử lại sau %ds", message, int(PARTIAL_RETRY_S))
            elif state == "missing" and self._current is None:
                _logger.warning("acm_config: %s - chưa có nguồn nào chạy", message)
            elif state == "missing":
                _logger.warning("acm_config: %s - GIỮ cấu hình cũ", message)
            else:
                _logger.error("acm_config: %s - GIỮ cấu hình cũ", message)
