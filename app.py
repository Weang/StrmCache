#!/usr/bin/env python3
"""
StrmCache - 网盘挂载缓存工具：转发网关 + 剧集下一集预缓存（单进程，仅标准库）.

Components:
  * Forwarder : STRM route forwarding (config["routes"]): configurable routes
                (name + listen port + target URL; path prefix is fixed to "/").
                Supports HTTP streaming, Range, redirects and WebSocket tunnelling.
  * Media proxy: media-library reverse proxy (config["proxies"], Emby / Jellyfin /
                飞牛影视). Protocol helpers live in media_proxy.py; playback streams
                are resolved back to the underlying STRM address so both modules
                share the same cache keys, and client progress reports are used to
                trigger prefetch.
  * Play cache: enabled for every route/proxy, tracked by the bytes actually
                delivered to clients. When the progress of the current episode reaches
                cache.trigger_percent, the next episode (resolved from the STRM library
                by cache.strm_root) is prefetched into cache.dir with 4 parallel
                Range connections, chunked at 4MB. Subsequent requests are served
                from local chunks.
  * Admin     : web UI + JSON API on ADMIN_PORT (default 5210), live config reload.
"""
from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import queue
import re
import select
import shutil
import signal
import socket
import ssl
import struct
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

import media_proxy

# --------------------------------------------------------------------------- constants
APP_VERSION = "1.0.0"
FROZEN = bool(getattr(sys, "frozen", False))


def _default_app_home() -> str:
    """桌面打包版（或显式设置 STRMCACHE_HOME）的配置/数据默认目录。"""
    explicit = os.environ.get("STRMCACHE_HOME", "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    if not FROZEN:
        return ""
    if sys.platform == "darwin":
        base = os.path.expanduser("~/Library/Application Support")
    elif os.name == "nt":
        base = os.environ.get("APPDATA") or os.path.join(os.path.expanduser("~"), "AppData", "Roaming")
    else:
        base = os.environ.get("XDG_DATA_HOME") or os.path.join(os.path.expanduser("~"), ".local", "share")
    return os.path.join(base, "StrmCache")


APP_HOME = _default_app_home()
if FROZEN:
    # PyInstaller 打包后源码/web 资源位于临时解压目录（_MEIPASS），不是可写目录
    BASE_DIR = getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(sys.executable)))
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if APP_HOME:
    _DEFAULT_CONFIG_PATH = os.path.join(APP_HOME, "config", "config.json")
    _DEFAULT_DATA_DIR = os.path.join(APP_HOME, "data")
    _USER_HOME = os.path.expanduser("~") or APP_HOME
    _DEFAULT_CACHE_ROOTS = [_USER_HOME]
    _DEFAULT_CACHE_DIR = os.path.join(_USER_HOME, "Movies" if sys.platform == "darwin" else "Videos", "StrmCache")
    _DEFAULT_STRM_ROOT = os.path.join(_USER_HOME, "Strm")
else:
    _DEFAULT_CONFIG_PATH = os.path.join(BASE_DIR, "config", "config.json")
    _DEFAULT_DATA_DIR = os.path.join(BASE_DIR, "data")
    _DEFAULT_CACHE_ROOTS = [os.path.join(BASE_DIR, "cache")]
    _DEFAULT_CACHE_DIR = ""
    _DEFAULT_STRM_ROOT = "/strm"
CONFIG_PATH = os.environ.get("CONFIG_PATH") or _DEFAULT_CONFIG_PATH
# 应用数据目录：保存缓存元数据与手动任务 JSON，与缓存文件目录分离，
# 缓存目录内只放视频文件，用户手动删除视频后不会出现残留的 json 元数据。
DATA_DIR = os.path.normpath(os.environ.get("DATA_DIR") or _DEFAULT_DATA_DIR)
META_DIR = os.path.join(DATA_DIR, "meta")
JOBS_FILE = os.path.join(DATA_DIR, "manual_jobs.json")
PROTECTED_FILE = os.path.join(DATA_DIR, "protected.json")
WEB_DIR = os.environ.get("WEB_DIR") or os.path.join(BASE_DIR, "web")
# 管理界面多页面静态资源：URL 路径 -> (web 目录内文件名, Content-Type)
WEB_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/manual": ("index.html", "text/html; charset=utf-8"),
    "/files": ("index.html", "text/html; charset=utf-8"),
    "/routes": ("routes.html", "text/html; charset=utf-8"),
    "/routes.html": ("routes.html", "text/html; charset=utf-8"),
    "/proxy": ("proxy.html", "text/html; charset=utf-8"),
    "/proxy.html": ("proxy.html", "text/html; charset=utf-8"),
    "/cache": ("cache.html", "text/html; charset=utf-8"),
    "/cache.html": ("cache.html", "text/html; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
    "/common.js": ("common.js", "application/javascript; charset=utf-8"),
}
ADMIN_PORT = int(os.environ.get("ADMIN_PORT", "5210"))
ROUTE_PORT_BASE = 5302  # 旧配置缺少监听端口时的默认起始端口；路径前缀固定为 /
ALLOWED_CACHE_ROOTS = [
    os.path.normpath(os.path.expanduser(p))
    for p in (os.environ.get("ALLOWED_CACHE_ROOTS") or os.pathsep.join(_DEFAULT_CACHE_ROOTS)).split(os.pathsep)
    if p.strip()
]
DEFAULT_CACHE_DIR = _DEFAULT_CACHE_DIR or os.path.join(ALLOWED_CACHE_ROOTS[0] if ALLOWED_CACHE_ROOTS else "/vol2", "StrmCache")
DEFAULT_STRM_ROOT = os.environ.get("STRM_ROOT") or _DEFAULT_STRM_ROOT

PROBE_TIMEOUT = 25.0
READ_TIMEOUT = 60.0
PROXY_TIMEOUT = 300.0
STREAM_BLOCK = 64 * 1024
INDEX_REFRESH_SEC = 300
RETRY_COOLDOWN_SEC = 300
PLAY_STOP_GRACE = 12.0  # 播放流全部断开后等待这段时间，再把播放缓存转为长期保留
PLAY_SHOW_GRACE = 8.0   # 播放流短暂中断（缓冲换段）期间仍视为正在播放的最长时间
PLAY_SEEK_GAP = 2.0     # 停顿超过该秒数后再出现的大跨度前跳才算用户 seek（连续缓冲预读不算）
PLAY_PAUSE_GAP = 3.0    # 播放流静默超过该秒数视为暂停/缓冲，恢复时冻结进度时钟
EMBY_REPORT_TTL = 45.0  # Emby/Jellyfin 播放进度上报的有效期（秒），过期回退本地时钟
PLAY_JUMP_TOL = 8 * 1024 * 1024  # 判定 seek 的字节容差
PREFETCH_WORKERS = 4  # 预取下一集时的 Range 并发连接数
CHUNK_SIZE_MB = 4     # 缓存分块大小（MB）
PLAY_PULL_DELAY_TENTHS = 20  # 起播后延迟 2 秒再开始整集拉取（0.1 秒为单位），先让播放器取完首个请求
# 索引/头信息定位：先读小样本探测容器结构，只把真正的索引分块作为第一阶段缓存
INDEX_HEAD_SAMPLE = 64 * 1024  # 解析容器索引时读取的头部/尾部样本大小
INDEX_SCAN_MAX_BOXES = 32      # MP4 顶层 box 扫描上限
INDEX_FALLBACK_TAIL_CHUNKS = 3  # 无法定位索引时的兜底：末尾分块数（MP4 的 moov 常在末尾）
UA_DEFAULT = "Mozilla/5.0 (StrmCache)"
EXT_BY_CONTENT_TYPE = {
    "video/mp4": ".mp4",
    "video/x-matroska": ".mkv",
    "video/matroska": ".mkv",
    "video/webm": ".webm",
    "video/quicktime": ".mov",
    "video/x-msvideo": ".avi",
    "video/x-flv": ".flv",
    "video/mp2t": ".ts",
    "video/mpeg": ".mpg",
}

# headers never forwarded on request
REQ_SKIP = {
    "host", "connection", "keep-alive", "proxy-connection", "transfer-encoding",
    "proxy-authenticate", "proxy-authorization", "te", "trailer", "upgrade",
    "content-length", "expect",
}
# headers never copied verbatim from upstream response
RESP_SKIP = {
    "connection", "keep-alive", "proxy-connection", "transfer-encoding", "te",
    "trailer", "upgrade", "content-length", "server", "date",
}
# headers dropped when streaming the play passthrough
PLAY_SKIP = {
    "connection", "keep-alive", "proxy-connection", "transfer-encoding",
    "proxy-authenticate", "proxy-authorization", "te", "trailer", "upgrade",
    "server", "date",
}
KEEP_UPSTREAM_HEADERS = ("Content-Type", "Content-Disposition", "ETag", "Last-Modified")


def default_config() -> dict:
    return {
        "cache": {
            "enabled": True,
            "prefetch_next": True,
            "play_prefix": "/api/strm/play/",
            "dir": DEFAULT_CACHE_DIR,
            "strm_root": DEFAULT_STRM_ROOT,
            "strm_auto_refresh": True,
            "strm_refresh_minutes": 5,
            "strm_watch_removed": False,
            "strm_watch_added": False,
            "strm_auto_cache_mode": "percent",
            "strm_auto_cache_percent": 50,
            "strm_auto_cache_minutes": 10,
            "trigger_percent": 80,
            "prefetch_minutes": 3,
            "parallel_caches": 2,
            "max_size_gb": 30,
        },
        "routes": [
            {"name": "OpenList", "listen": 5302, "target": "http://127.0.0.1:5244",
             "enabled": True},
        ],
        "proxies": [],
    }


def public_config(cfg: dict) -> dict:
    c = json.loads(json.dumps(cfg))
    for section in ("routes", "proxies"):
        for r in c.get(section, []):
            r.pop("prefix", None)
            r.pop("cache_play", None)
    return c


def storage_config(cfg: dict) -> dict:
    c = json.loads(json.dumps(cfg))
    for section in ("routes", "proxies"):
        for r in c.get(section, []):
            r.pop("prefix", None)
    return c


def get_local_ips() -> list[str]:
    """Best-effort list of this machine's non-loopback IPv4 addresses (primary first)."""
    ips: list[str] = []

    def add(ip: str | None):
        if ip and not ip.startswith("127.") and ":" not in ip and ip not in ips:
            ips.append(ip)

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            add(s.getsockname()[0])
        finally:
            s.close()
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            add(info[4][0])
    except OSError:
        pass
    try:
        for ip in socket.gethostbyname_ex(socket.gethostname())[2]:
            add(ip)
    except OSError:
        pass
    return ips or ["127.0.0.1"]


def browse_dirs(raw_path: str, fallback: str = "") -> dict:
    """List sub-directories of a server-side path for the web folder picker."""
    def roots() -> list[dict]:
        out: list[dict] = []

        def add(name: str, p: str):
            p = os.path.abspath(os.path.expanduser(p)) if p else ""
            if p and os.path.isdir(p) and all(x["path"] != p for x in out):
                out.append({"name": name, "path": p})

        add("根目录", os.sep)
        add("家目录", os.path.expanduser("~"))
        if os.path.isdir("/Volumes"):
            add("/Volumes", "/Volumes")
        add("当前配置", fallback)
        return out

    given = str(raw_path or "").strip()
    if given:
        target = os.path.abspath(os.path.expanduser(given))
    else:
        fb = os.path.abspath(os.path.expanduser(fallback)) if fallback else ""
        home = os.path.expanduser("~")
        target = fb if fb and os.path.isdir(fb) else (home if os.path.isdir(home) else os.sep)
    base = {"path": target, "parent": None, "dirs": [], "roots": roots(), "error": ""}
    parent = os.path.dirname(target)
    base["parent"] = parent if parent and parent != target else None
    if not os.path.isdir(target):
        base["error"] = "目录不存在或无法访问"
        return base
    dirs: list[dict] = []
    try:
        with os.scandir(target) as it:
            for ent in it:
                if ent.name.startswith("."):
                    continue
                try:
                    if ent.is_dir(follow_symlinks=True):
                        dirs.append({"name": ent.name, "path": os.path.join(target, ent.name)})
                except OSError:
                    continue
    except PermissionError:
        base["error"] = "没有权限读取该目录"
        return base
    except OSError as e:
        base["error"] = f"读取目录失败: {e}"
        return base
    dirs.sort(key=lambda d: d["name"].lower())
    base["dirs"] = dirs[:1000]
    return base


# --------------------------------------------------------------------------- logging
class LogRing(logging.Handler):
    def __init__(self, cap: int = 300):
        super().__init__()
        self.buf: deque[str] = deque(maxlen=cap)
        self._ring_lock = threading.Lock()

    def emit(self, record):
        try:
            msg = self.format(record)
        except Exception:
            msg = record.getMessage()
        with self._ring_lock:
            self.buf.append(msg)

    def tail(self, n: int = 80) -> list[str]:
        with self._ring_lock:
            return list(self.buf)[-n:]


log = logging.getLogger("StrmCache")


def setup_logging():
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%H:%M:%S")
    stream = sys.stdout
    if stream is None:
        # 桌面窗口模式（PyInstaller --windowed）没有控制台，日志写入数据目录
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            stream = open(os.path.join(DATA_DIR, "strmcache.log"), "a", encoding="utf-8", errors="replace", buffering=1)
            sys.stdout = stream
            sys.stderr = stream
        except OSError:
            stream = open(os.devnull, "w")
    sh = logging.StreamHandler(stream)
    sh.setFormatter(fmt)
    ring = LogRing()
    ring.setFormatter(fmt)
    log.addHandler(sh)
    log.addHandler(ring)
    log.setLevel(logging.INFO)
    log.propagate = False
    return ring


# --------------------------------------------------------------------------- config validation
class ConfigError(ValueError):
    pass


def _int_field(v, label: str, lo: int, hi: int) -> int:
    if isinstance(v, bool):
        raise ConfigError(f"{label} 必须是整数")
    try:
        n = int(str(v).strip())
    except Exception:
        raise ConfigError(f"{label} 必须是整数")
    if n < lo or n > hi:
        raise ConfigError(f"{label} 需在 {lo}~{hi} 之间")
    return n


def _bool_field(v, default=False) -> bool:
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("1", "true", "yes", "on")


def normalize_prefix(raw) -> str:
    s = str(raw if raw is not None else "/").strip()
    if not s:
        s = "/"
    if not s.startswith("/"):
        s = "/" + s
    if s == "/":
        return "/"
    if "?" in s or "#" in s or any(ch.isspace() for ch in s):
        raise ConfigError("路径前缀不能包含空格、? 或 #")
    if "//" in s:
        raise ConfigError("路径前缀不能包含连续的 /")
    while len(s) > 1 and s.endswith("/"):
        s = s[:-1]
    if not re.match(r"^/[A-Za-z0-9_\-./]+$", s):
        raise ConfigError("路径前缀只支持字母、数字、-、_、.、/")
    return s


def normalize_play_prefix(raw) -> str:
    s = str(raw if raw is not None else "/api/strm/play/").strip() or "/api/strm/play/"
    if not s.startswith("/"):
        s = "/" + s
    if not s.endswith("/"):
        s += "/"
    if "?" in s or "#" in s or "//" in s or any(ch.isspace() for ch in s):
        raise ConfigError("播放路径前缀不合法")
    return s


def normalize_target(raw) -> str:
    s = str(raw or "").strip()
    if not s:
        raise ConfigError("目标地址不能为空")
    if "://" not in s:
        s = "http://" + s
    u = urlsplit(s)
    if u.scheme not in ("http", "https"):
        raise ConfigError(f"目标地址只支持 http/https: {raw}")
    if not u.hostname:
        raise ConfigError(f"目标地址无效: {raw}")
    try:
        port = u.port
    except ValueError:
        raise ConfigError(f"目标端口无效: {raw}")
    if u.path not in ("", "/") or u.query or u.fragment:
        raise ConfigError(f"目标地址只填到端口即可（不要带路径/参数）: {raw}")
    default_port = 443 if u.scheme == "https" else 80
    port = port or default_port
    if not (1 <= port <= 65535):
        raise ConfigError(f"目标端口无效: {raw}")
    host = u.hostname
    if ":" in host:
        host = f"[{host}]"
    netloc = host if port == default_port else f"{host}:{port}"
    return f"{u.scheme}://{netloc}"


def _path_within(path: str, root: str) -> bool:
    """path 是否位于 root 之下（排除仅前缀相似的兄弟目录），兼容 Windows 分隔符与大小写。"""
    path = os.path.normpath(path)
    root = os.path.normpath(root)
    if os.name == "nt":
        path, root = os.path.normcase(path), os.path.normcase(root)
        sep = "\\"
    else:
        sep = "/"
    return path == root or path.startswith(root.rstrip(sep) + sep)


def _same_path(a: str, b: str) -> bool:
    return os.path.normcase(os.path.normpath(a)) == os.path.normcase(os.path.normpath(b))


def normalize_config(raw, old: dict | None = None) -> dict:
    if not isinstance(raw, dict):
        raise ConfigError("配置格式错误")

    # cache settings
    c_raw = raw.get("cache") if isinstance(raw.get("cache"), dict) else {}
    old_c = old["cache"] if old else default_config()["cache"]

    def pick(key, default):
        return c_raw[key] if key in c_raw else default

    cache_dir = str(pick("dir", old_c["dir"]) or "").strip()
    if not cache_dir:
        raise ConfigError("缓存目录不能为空")
    if not os.path.isabs(cache_dir):
        raise ConfigError("缓存目录必须是绝对路径")
    cache_dir = os.path.normpath(cache_dir)
    if not any(_path_within(cache_dir, root) for root in ALLOWED_CACHE_ROOTS):
        raise ConfigError(f"缓存目录必须位于允许的路径下: {', '.join(ALLOWED_CACHE_ROOTS)}")
    if any(_same_path(cache_dir, root) for root in ALLOWED_CACHE_ROOTS) or os.path.dirname(cache_dir) == cache_dir:
        raise ConfigError("缓存目录请使用允许路径下的子目录")

    strm_root = str(pick("strm_root", old_c["strm_root"]) or "").strip()
    if not strm_root or not os.path.isabs(strm_root):
        raise ConfigError("STRM 索引目录必须是绝对路径")
    strm_root = os.path.normpath(strm_root)

    raw_refresh = pick("strm_refresh_minutes", None)
    if raw_refresh is None:
        # 兼容旧配置：仅记录 strm_auto_refresh 开关时，开启默认 5 分钟，关闭视为间隔 0
        raw_refresh = 5 if _bool_field(pick("strm_auto_refresh", old_c.get("strm_auto_refresh", True)), True) else 0
    strm_refresh_minutes = _int_field(raw_refresh, "STRM 索引刷新间隔", 0, 1440)
    auto_mode = str(pick("strm_auto_cache_mode", old_c.get("strm_auto_cache_mode", "percent")) or "").strip().lower()
    if auto_mode not in ("percent", "minutes"):
        auto_mode = "percent"
    cache = {
        "enabled": True,  # 播放缓存默认且始终开启，不提供关闭开关
        "prefetch_next": _bool_field(pick("prefetch_next", old_c["prefetch_next"]), True),
        "play_prefix": normalize_play_prefix(pick("play_prefix", old_c["play_prefix"])),
        "dir": cache_dir,
        "strm_root": strm_root,
        "strm_auto_refresh": strm_refresh_minutes > 0,
        "strm_refresh_minutes": strm_refresh_minutes,
        "strm_watch_removed": _bool_field(pick("strm_watch_removed", old_c.get("strm_watch_removed", False)), False),
        "strm_watch_added": _bool_field(pick("strm_watch_added", old_c.get("strm_watch_added", False)), False),
        "strm_auto_cache_mode": auto_mode,
        "strm_auto_cache_percent": _int_field(
            pick("strm_auto_cache_percent", old_c.get("strm_auto_cache_percent", 50)), "新增 STRM 自动缓存百分比", 1, 100
        ),
        "strm_auto_cache_minutes": _int_field(
            pick("strm_auto_cache_minutes", old_c.get("strm_auto_cache_minutes", 10)), "新增 STRM 自动缓存分钟数", 1, 1440
        ),
        "trigger_percent": _int_field(pick("trigger_percent", old_c["trigger_percent"]), "触发进度", 10, 100),
        "prefetch_minutes": _int_field(
            pick("prefetch_minutes", old_c.get("prefetch_minutes", 3)), "预取停止时长", 0, 720
        ),
        "parallel_caches": _int_field(
            pick("parallel_caches", old_c.get("parallel_caches", 2)), "手动预缓存并行数量", 1, 16
        ),
        "max_size_gb": _int_field(pick("max_size_gb", old_c["max_size_gb"]), "缓存上限", 1, 10000),
    }

    # 旧配置兼容：早期版本把 Emby/Jellyfin 反代也混在 routes 里，首次加载时自动迁移到 proxies
    if raw.get("proxies") is None and old is None and isinstance(raw.get("routes"), list):
        kept_routes, migrated_proxies = [], []
        for r in raw["routes"]:
            if isinstance(r, dict) and media_proxy.looks_like_library(r.get("name"), r.get("target")):
                moved = dict(r)
                moved.pop("kind", None)
                moved["cache_play"] = True
                migrated_proxies.append(moved)
            else:
                kept_routes.append(r)
        raw = dict(raw)
        raw["routes"] = kept_routes
        raw["proxies"] = migrated_proxies

    # routes = STRM 路由转发；proxies = 媒体库反向代理。两者共用监听端口命名空间
    used_ports: set[int] = set()
    next_auto = [ROUTE_PORT_BASE]

    def norm_entries(items_raw, old_items, label: str, is_proxy: bool):
        if items_raw is None:
            items_raw = old_items
        if not isinstance(items_raw, list):
            raise ConfigError(f"{'proxies' if is_proxy else 'routes'} 必须是数组")
        out = []
        for i, r in enumerate(items_raw):
            if not isinstance(r, dict):
                raise ConfigError(f"第 {i + 1} 个{label}格式错误")
            name = str(r.get("name") or "").strip()
            if not name:
                raise ConfigError(f"第 {i + 1} 个{label}缺少名称")
            if len(name) > 40:
                raise ConfigError(f"{label}名称过长（最多 40 字符）: {name}")
            if r.get("listen") is None or str(r.get("listen")).strip() == "":
                while next_auto[0] == ADMIN_PORT or next_auto[0] in used_ports:
                    next_auto[0] += 1
                if next_auto[0] > 65535:
                    raise ConfigError("没有可用的监听端口")
                listen = next_auto[0]
                next_auto[0] += 1
            else:
                listen = _int_field(r.get("listen"), f"{label}「{name}」监听端口", 1024, 65535)
            if listen == ADMIN_PORT:
                raise ConfigError(f"{label}「{name}」监听端口 {listen} 与管理端口冲突")
            if listen in used_ports:
                raise ConfigError(f"监听端口 {listen} 被多条路由/反向代理重复使用")
            used_ports.add(listen)
            target = normalize_target(r.get("target"))
            entry = {
                "name": name,
                "listen": listen,
                "prefix": "/",
                "target": target,
                # 路由与反代只要添加就默认启用播放缓存（旧配置的 cache_play=false 一并忽略）
                "cache_play": True,
                "enabled": _bool_field(r.get("enabled"), True),
            }
            out.append(entry)
        return out

    old_routes = old["routes"] if old else []
    old_proxies = old.get("proxies", []) if old else []
    routes = norm_entries(raw.get("routes"), old_routes, "路由", False)
    proxies = norm_entries(raw.get("proxies"), old_proxies, "媒体库反代", True)

    return {"cache": cache, "routes": routes, "proxies": proxies}


# --------------------------------------------------------------------------- upstream helpers
def parse_target(target: str):
    u = urlsplit(target if "://" in target else "http://" + target)
    scheme = u.scheme or "http"
    host = u.hostname or "127.0.0.1"
    port = u.port or (443 if scheme == "https" else 80)
    return scheme, host, port


def _host_header(scheme: str, host: str, port: int) -> str:
    default = 443 if scheme == "https" else 80
    h = f"[{host}]" if ":" in host else host
    return h if port == default else f"{h}:{port}"


def _connect(scheme: str, host: str, port: int, timeout: float):
    if scheme == "https":
        ctx = ssl._create_unverified_context()
        return http.client.HTTPSConnection(host, port, timeout=timeout, context=ctx)
    return http.client.HTTPConnection(host, port, timeout=timeout)


def _set_nodelay(conn):
    sock = getattr(conn, "sock", None)
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


def resp_read(resp, n: int) -> bytes:
    """Read up to n bytes as soon as data arrives (avoid waiting for a full block)."""
    read1 = getattr(resp, "read1", None)
    if read1 is not None:
        try:
            return read1(n)
        except Exception:
            pass
    return resp.read(n)


def open_upstream(target: str, method: str, path: str, headers: dict, timeout: float):
    """Open a request to target, following up to 4 redirects. Returns (conn, resp)."""
    scheme, host, port = parse_target(target)
    req_path = path
    conn = None
    resp = None
    for _hop in range(5):
        conn = _connect(scheme, host, port, timeout)
        h = {"Host": _host_header(scheme, host, port), "User-Agent": UA_DEFAULT}
        h.update(headers)
        try:
            conn.connect()
            _set_nodelay(conn)
            conn.request(method, req_path, headers=h)
            resp = conn.getresponse()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
        if resp.status in (301, 302, 303, 307, 308):
            loc = resp.getheader("Location")
            if not loc:
                return conn, resp
            try:
                resp.read(65536)
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            u = urlsplit(loc)
            if not u.hostname:
                return None, None
            scheme = u.scheme or scheme
            host = u.hostname
            port = u.port or (443 if scheme == "https" else 80)
            req_path = (u.path or "/") + (("?" + u.query) if u.query else "")
            continue
        return conn, resp
    return conn, resp


def probe_upstream(target: str, path: str):
    """Return (total, headers) for a play URL path via Range 0-1."""
    conn, resp = open_upstream(target, "GET", path, {"Range": "bytes=0-1", "User-Agent": UA_DEFAULT}, PROBE_TIMEOUT)
    if conn is None or resp is None:
        raise RuntimeError("probe failed: no response")
    try:
        status = resp.status
        hdrs = {k: resp.getheader(k) for k in KEEP_UPSTREAM_HEADERS}
        if status == 206:
            cr = resp.getheader("Content-Range") or ""
            m = re.match(r"bytes\s+(\d+)-(\d+)/(\d+)", cr)
            if not m:
                raise RuntimeError(f"bad Content-Range: {cr!r}")
            return int(m.group(3)), hdrs
        if status == 200:
            cl = resp.getheader("Content-Length")
            if not cl:
                raise RuntimeError("200 without Content-Length")
            return int(cl), hdrs
        raise RuntimeError(f"probe HTTP {status}")
    finally:
        try:
            resp.read(64)
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- media duration
def fetch_range(target: str, path: str, start: int, end: int) -> bytes:
    """Fetch a byte range from upstream (used for lightweight duration probing)."""
    if end < start:
        return b""
    conn, resp = open_upstream(
        target, "GET", path,
        {"Range": f"bytes={start}-{end}", "User-Agent": UA_DEFAULT}, PROBE_TIMEOUT,
    )
    if conn is None or resp is None or resp.status not in (200, 206):
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        return b""
    try:
        if resp.status == 200 and start > 0:
            return b""
        want = end - start + 1
        buf = bytearray()
        while len(buf) < want:
            chunk = resp_read(resp, min(65536, want - len(buf)))
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _ebml_vint(buf: bytes, pos: int, keep_marker: bool = False):
    if pos >= len(buf):
        raise ValueError("eof")
    b = buf[pos]
    if b == 0:
        raise ValueError("invalid vint")
    mask = 0x80
    length = 1
    while not (b & mask):
        mask >>= 1
        length += 1
        if length > 8:
            raise ValueError("vint too long")
    if pos + length > len(buf):
        raise ValueError("eof")
    if keep_marker:
        val = b
        for i in range(1, length):
            val = (val << 8) | buf[pos + i]
    else:
        val = b & (mask - 1)
        for i in range(1, length):
            val = (val << 8) | buf[pos + i]
    return val, length


def _mkv_duration(buf: bytes) -> float:
    """Parse Matroska/WebM Info -> Duration (seconds)."""
    res = {"scale": 1000000, "dur": 0.0}

    def walk(start: int, end: int, depth: int) -> bool:
        pos = start
        while pos + 2 <= end and pos < len(buf):
            try:
                eid, il = _ebml_vint(buf, pos, True)
                sz, sl = _ebml_vint(buf, pos + il, False)
            except ValueError:
                return False
            p = pos + il + sl
            if p > len(buf):
                return False
            unknown = sz == (1 << (7 * sl)) - 1
            child_end = end if unknown else min(end, p + sz)
            if eid == 0x2AD7B1 and sz <= 8 and p + sz <= len(buf):
                res["scale"] = int.from_bytes(buf[p:p + sz], "big") or 1000000
            elif eid == 0x4489 and p + sz <= len(buf):
                raw = buf[p:p + sz]
                if len(raw) == 4:
                    res["dur"] = struct.unpack(">f", raw)[0]
                elif len(raw) == 8:
                    res["dur"] = struct.unpack(">d", raw)[0]
                if res["dur"] > 0:
                    return True
            elif eid == 0x1549A966 and depth < 4 and not unknown:
                # Info：解析其中的 TimestampScale / Duration
                if walk(p, child_end, depth + 1):
                    return True
            elif eid == 0x18538067 and depth < 4:
                # Segment 大小未知（全 1）或为占位 0：直接遍历到缓冲区末尾，
                # 兼容部分封装器把 Segment 写成 0 但 Info/Tracks 仍紧随其后的文件
                if unknown or sz == 0:
                    if walk(p, end, depth + 1):
                        return True
                elif walk(p, child_end, depth + 1):
                    return True
            if eid == 0x1F43B675:  # Cluster: no more metadata after this
                return False
            pos = p + sz
        return False

    walk(0, len(buf), 0)
    d = res["dur"]
    if d <= 0:
        return 0.0
    sec = d * res["scale"] / 1e9
    return sec if 0.5 <= sec <= 86400 else 0.0


def _mkv_cluster_end_ms(buf: bytes, tc: int, data_start: int, csize: int) -> int:
    """估算一个 Cluster 内最后一个 Block 的时间戳（毫秒）；兼容被截断的末尾簇。"""
    max_ts = tc
    limit = min(len(buf), data_start + csize) if csize and csize > 0 else len(buf)

    def parse_block(p: int, blen: int):
        nonlocal max_ts
        if blen < 4 or p + 4 > limit:
            return
        try:
            _track, tl = _ebml_vint(buf, p, False)
        except ValueError:
            return
        if tl <= 0 or p + tl + 2 > limit:
            return
        rel = int.from_bytes(buf[p + tl:p + tl + 2], "big", signed=True)
        ts = tc + rel
        if ts > max_ts:
            max_ts = ts

    q = data_start
    for _ in range(20000):
        if q + 2 > limit:
            break
        try:
            eid, hlen, sz = _ebml_header_at(buf, q)
        except ValueError:
            break
        if sz is None or sz < 0:
            break
        p = q + hlen
        dend = min(limit, p + sz)
        if eid == 0xA3:  # SimpleBlock
            parse_block(p, sz)
        elif eid == 0xA0:  # BlockGroup -> Block + BlockDuration
            r = p
            while r + 2 <= dend:
                try:
                    cid, ch, cs = _ebml_header_at(buf, r)
                except ValueError:
                    break
                if cid == 0xA1:
                    parse_block(r + ch, cs)
                r += ch + cs
        q = q + hlen + sz
        if q <= p:
            break
    return max_ts


def _mkv_tail_duration(target: str, path: str, total: int) -> float:
    """Info/Duration 缺失或为 0 时的兜底：扫描文件尾部 Cluster 时间戳估算视频时长。"""
    if total <= 0:
        return 0.0
    scan_len = min(total, 4 * 1024 * 1024)
    start = total - scan_len
    buf = fetch_range(target, path, start, total - 1)
    if len(buf) < 16:
        return 0.0
    clusters = []
    pos = len(buf)
    for _ in range(16):
        i = buf.rfind(b"\x1f\x43\xb6\x75", 0, pos)
        if i < 0:
            break
        pos = i
        if i + 8 > len(buf):
            continue
        try:
            eid, hlen, csize = _ebml_header_at(buf, i)
        except ValueError:
            continue
        if eid != 0x1F43B675 or csize is None:
            continue
        p = i + hlen
        if p + 2 > len(buf):
            continue
        try:
            cid, chlen, csz = _ebml_header_at(buf, p)
        except ValueError:
            continue
        # Cluster 首个子元素必须是 Timecode（0xE7），用于过滤块数据里的偶然字节匹配
        if cid != 0xE7 or not (1 <= csz <= 8) or p + chlen + csz > len(buf):
            continue
        tc = int.from_bytes(buf[p + chlen:p + chlen + csz], "big")
        if not (0 <= tc <= 7 * 86400 * 1000):
            continue
        clusters.append((i, tc, p + chlen + csz, csize))
        if len(clusters) >= 6:
            break
    if not clusters:
        return 0.0
    clusters.sort(key=lambda x: x[0])
    _i, last_tc, data_start, csize = clusters[-1]
    end_ms = _mkv_cluster_end_ms(buf, last_tc, data_start, csize)
    diffs = [clusters[j + 1][1] - clusters[j][1]
             for j in range(len(clusters) - 1) if clusters[j + 1][1] > clusters[j][1]]
    step = sorted(diffs)[len(diffs) // 2] if diffs else 0
    # 最后一个块时间戳通常还差最后的帧时长；用相邻簇间隔（上限 5 秒）补齐
    end_ms += min(step, 5000) if step > 0 else 1000
    sec = end_ms / 1000.0
    return sec if 0.5 <= sec <= 86400 else 0.0


def _mp4_mvhd_duration(buf: bytes) -> float:
    idx = 0
    while True:
        i = buf.find(b"mvhd", idx)
        if i < 0:
            return 0.0
        p = i + 4
        try:
            ver = buf[p]
            if ver == 0 and p + 20 <= len(buf):
                timescale = int.from_bytes(buf[p + 12:p + 16], "big")
                duration = int.from_bytes(buf[p + 16:p + 20], "big")
            elif ver == 1 and p + 32 <= len(buf):
                timescale = int.from_bytes(buf[p + 20:p + 24], "big")
                duration = int.from_bytes(buf[p + 24:p + 32], "big")
            else:
                idx = i + 4
                continue
        except IndexError:
            return 0.0
        if timescale > 0 and duration > 0:
            sec = duration / timescale
            if 0.5 <= sec <= 86400:
                return sec
        idx = i + 4


def _mp4_duration(target: str, path: str, total: int) -> float:
    pos = 0
    for _ in range(64):
        if pos + 8 > total:
            break
        hdr = fetch_range(target, path, pos, min(total - 1, pos + 15))
        if len(hdr) < 8:
            break
        size = int.from_bytes(hdr[0:4], "big")
        typ = hdr[4:8]
        header = 8
        if size == 1:
            if len(hdr) < 16:
                break
            size = int.from_bytes(hdr[8:16], "big")
            header = 16
        elif size == 0:
            size = total - pos
        if size < header:
            break
        if typ == b"moov":
            head = fetch_range(target, path, pos, min(total - 1, pos + min(size, 65536) - 1))
            return _mp4_mvhd_duration(head)
        pos += size
    return 0.0


def probe_duration(target: str, path: str, total: int) -> float:
    if total <= 0:
        return 0.0
    head_len = min(total, 256 * 1024)
    head = fetch_range(target, path, 0, head_len - 1)
    if len(head) >= 4 and head[:4] == b"\x1a\x45\xdf\xa3":
        dur = _mkv_duration(head)
        if dur <= 0 and total > head_len:
            more = fetch_range(target, path, head_len, min(total - 1, head_len + 768 * 1024 - 1))
            dur = _mkv_duration(head + more)
        if dur <= 0:
            # 部分 MKV 的 Info/Duration 为 0 或缺失（如 mkvmerge 流式封装），用尾部簇时间戳兜底
            dur = _mkv_tail_duration(target, path, total)
        return dur
    if len(head) >= 12 and head[4:8] in (b"ftyp", b"moov", b"mdat", b"free", b"wide", b"skip"):
        dur = _mp4_mvhd_duration(head)
        if dur > 0:
            return dur
        return _mp4_duration(target, path, total)
    return 0.0


# --------------------------------------------------------------------------- container index planning
# 不同容器的「索引 / 头信息」位置不同：
#   MP4/MOV  : ftyp + moov（faststart 在头部，默认在末尾）
#   MKV/WebM : EBML 头 + SeekHead/Info/Tracks 在头部，Cues 索引通常在末尾（由 SeekHead 指向）
#   FLV      : 头部的 onMetaData 脚本 Tag（含时长与关键帧索引）
#   AVI      : 头部 hdrl + 末尾 idx1
#   MPEG-TS  : 无全局索引，只有开头周期性的 PAT/PMT 表
# 缓存任务开始前先用很小的 Range 探测出索引所在字节区间，转成待缓存的分块，
# 第一阶段只缓存这些分块，全部就绪后再开始缓存音视频帧数据。
CONTAINER_BY_EXT = {
    ".mp4": "mp4", ".m4v": "mp4", ".mov": "mp4", ".3gp": "mp4", ".3g2": "mp4", ".f4v": "mp4",
    ".mkv": "mkv", ".webm": "mkv", ".mka": "mkv",
    ".flv": "flv",
    ".avi": "avi", ".divx": "avi",
    ".ts": "ts", ".m2ts": "ts", ".mts": "ts", ".mpg": "ts", ".mpeg": "ts", ".vob": "ts", ".m2v": "ts",
}
CONTAINER_BY_CTYPE = {
    "video/mp4": "mp4", "video/x-m4v": "mp4", "video/quicktime": "mp4",
    "video/x-matroska": "mkv", "video/matroska": "mkv", "video/webm": "mkv",
    "video/x-flv": "flv", "video/x-msvideo": "avi", "video/avi": "avi", "video/msvideo": "avi",
    "video/mp2t": "ts", "video/mpeg": "ts", "video/mp2p": "ts",
}
MKV_SEEK_HEAD = 0x114D9B74
MKV_INFO = 0x1549A966
MKV_TRACKS = 0x1654AE6B
MKV_CLUSTER = 0x1F43B675
MKV_CUES = 0x1C53BB6B


def _container_family(path: str, headers: dict | None) -> str:
    """按 STRM 播放地址的扩展名与上游 Content-Type 判断容器类型（拿到 STRM 即可判断）。"""
    url_path = unquote(urlsplit(path).path)
    ext = os.path.splitext(os.path.basename(url_path))[1].lower()
    fam = CONTAINER_BY_EXT.get(ext)
    if fam:
        return fam
    for k, v in (headers or {}).items():
        if k.lower() == "content-type" and v:
            ct = str(v).split(";", 1)[0].strip().lower()
            fam = CONTAINER_BY_CTYPE.get(ct)
            if fam:
                return fam
            break
    return ""


def _sniff_container(target: str, path: str, total: int) -> str:
    """没有扩展名/Content-Type 线索时，读开头几十字节按魔数判断容器类型。"""
    if total <= 0:
        return ""
    head = fetch_range(target, path, 0, min(total - 1, 511))
    if not head:
        return ""
    if head[:4] == b"\x1a\x45\xdf\xa3":
        return "mkv"
    if head[:3] == b"FLV":
        return "flv"
    if len(head) >= 12 and head[:4] == b"RIFF" and head[8:12] == b"AVI ":
        return "avi"
    if len(head) >= 12 and head[4:8] in (b"ftyp", b"styp", b"free", b"moov", b"mdat", b"wide", b"skip", b"moof"):
        return "mp4"
    for pack_size in (188, 192):
        if len(head) > pack_size + 1 and head[0] == 0x47 and head[pack_size] == 0x47:
            return "ts"
    return ""


def _ebml_header_at(buf: bytes, pos: int):
    eid, il = _ebml_vint(buf, pos, True)
    sz, sl = _ebml_vint(buf, pos + il, False)
    unknown = sz == (1 << (7 * sl)) - 1
    return eid, il + sl, (None if unknown else sz)


def _mkv_element_range(target: str, path: str, pos: int, total: int):
    """读取指定偏移的 EBML 元素头，返回该元素的字节区间 [start, end]。"""
    if pos < 0 or pos + 2 > total:
        return None
    hdr = fetch_range(target, path, pos, min(total - 1, pos + 15))
    if len(hdr) < 2:
        return None
    try:
        _eid, hdr_len, sz = _ebml_header_at(hdr, 0)
    except ValueError:
        return None
    if sz is None or sz <= 0 or hdr_len + sz > total - pos:
        return None
    return [pos, pos + hdr_len + sz - 1]


def _parse_mkv_seekhead(buf: bytes, start: int, end: int, out: dict):
    """解析 SeekHead 内每个 Seek 条目：SeekID -> 相对 Segment 数据区的 SeekPosition。"""
    pos = start
    while pos + 2 <= end and pos < len(buf):
        try:
            eid, hlen, sz = _ebml_header_at(buf, pos)
        except ValueError:
            return
        if sz is None:
            return
        p = pos + hlen
        dend = min(end, p + sz)
        if eid == 0x4DBB:
            sid = None
            spos = None
            q = p
            while q + 2 <= dend:
                try:
                    e2, h2, s2 = _ebml_header_at(buf, q)
                except ValueError:
                    break
                if s2 is None:
                    break
                d2 = q + h2
                de2 = min(dend, d2 + s2)
                if e2 == 0x53AB and s2 <= 8:
                    sid = int.from_bytes(buf[d2:de2], "big")
                elif e2 == 0x53AC and s2 <= 8:
                    spos = int.from_bytes(buf[d2:de2], "big")
                q = d2 + s2
            if sid is not None and spos is not None:
                out[sid] = spos
        pos = p + sz


def _locate_mp4_index(target: str, path: str, total: int, chunk_size: int):
    ranges: list[list[int]] = []
    moov_at = None
    pos = 0
    for _ in range(INDEX_SCAN_MAX_BOXES):
        if pos + 8 > total:
            break
        hdr = fetch_range(target, path, pos, min(total - 1, pos + 15))
        if len(hdr) < 8:
            break
        size = int.from_bytes(hdr[0:4], "big")
        typ = hdr[4:8]
        hlen = 8
        if size == 1:
            if len(hdr) < 16:
                break
            size = int.from_bytes(hdr[8:16], "big")
            hlen = 16
        elif size == 0:
            size = total - pos
        if size < hlen or pos + size > total:
            break
        if typ in (b"ftyp", b"styp"):
            ranges.append([pos, pos + size - 1])
        elif typ in (b"moov", b"sidx", b"mfra"):
            ranges.append([pos, pos + size - 1])
            if typ == b"moov":
                moov_at = pos
                break
        pos += size
    if moov_at is None:
        return None
    where = "头部" if moov_at < total * 0.5 else "尾部"
    return {"kind": "mp4", "label": f"MP4 moov 在{where}", "ranges": _merge_intervals(ranges)}


def _locate_mkv_index(target: str, path: str, total: int, chunk_size: int):
    sample = fetch_range(target, path, 0, min(total - 1, 256 * 1024 - 1))
    if len(sample) < 8 or sample[:4] != b"\x1a\x45\xdf\xa3":
        return None
    try:
        eid, hlen, sz = _ebml_header_at(sample, 0)
    except ValueError:
        return None
    if eid != 0x1A45DFA3 or sz is None:
        return None
    ranges: list[list[int]] = [[0, hlen + sz - 1]]
    pos = hlen + sz
    if pos + 4 > len(sample):
        return None
    try:
        eid, hlen, seg_sz = _ebml_header_at(sample, pos)
    except ValueError:
        return None
    if eid != 0x18538067:
        return None
    seg_data = pos + hlen
    # Segment 大小未知（None）或占位 0 时都按文件剩余部分处理
    seg_end = min(total, seg_data + seg_sz) if seg_sz else total
    seeks: dict[int, int] = {}
    cur = seg_data
    cues_at = None
    while cur + 2 <= len(sample) and cur < seg_end:
        try:
            cid, chlen, csz = _ebml_header_at(sample, cur)
        except ValueError:
            break
        if csz is None:
            break
        dend = cur + chlen + csz
        if dend > total:
            break
        if cid in (MKV_SEEK_HEAD, MKV_INFO, MKV_TRACKS):
            ranges.append([cur, dend - 1])
            if cid == MKV_SEEK_HEAD:
                try:
                    _parse_mkv_seekhead(sample, cur + chlen, min(dend, len(sample)), seeks)
                except Exception:  # noqa
                    pass
        elif cid == MKV_CUES:
            ranges.append([cur, dend - 1])
            cues_at = cur
            break
        elif cid == MKV_CLUSTER:
            # 头部样本已经走到 Cluster，后面的顶层元素只能靠 SeekHead 定位
            if dend <= len(sample):
                break
            break
        cur = dend
    for sid, rel in seeks.items():
        if sid not in (MKV_INFO, MKV_TRACKS, MKV_CUES):
            continue
        abs_pos = seg_data + rel
        if any(r[0] == abs_pos for r in ranges):
            continue
        rng = _mkv_element_range(target, path, abs_pos, total)
        if rng:
            ranges.append(rng)
            if sid == MKV_CUES:
                cues_at = abs_pos
    if cues_at is None:
        start = max(0, total - chunk_size * INDEX_FALLBACK_TAIL_CHUNKS)
        ranges.append([start, total - 1])
        label = "MKV/WebM Cues 未定位（按尾部兜底）"
    else:
        where = "头部" if cues_at < total * 0.5 else "尾部"
        label = f"MKV/WebM Cues 在{where}"
    return {"kind": "mkv", "label": label, "ranges": _merge_intervals(ranges)}


def _locate_flv_index(target: str, path: str, total: int, chunk_size: int):
    sample = fetch_range(target, path, 0, min(total - 1, INDEX_HEAD_SAMPLE - 1))
    if len(sample) < 13 or sample[:3] != b"FLV":
        return None
    # FLV 头 9 字节 + PreviousTagSize0 4 字节，随后是第一个 Tag（onMetaData 脚本 Tag 大多在最前）
    tag_off = 13
    if len(sample) >= tag_off + 11 and sample[tag_off] == 0x12:
        ds = sample[tag_off + 1] | (sample[tag_off + 2] << 8) | (sample[tag_off + 3] << 16)
        end = tag_off + 11 + ds
        if 0 < end <= total:
            return {"kind": "flv", "label": "FLV 元数据/关键帧索引在头部",
                    "ranges": [[0, end - 1]]}
    return {"kind": "flv", "label": "FLV 元数据在头部（按头部兜底）",
            "ranges": [[0, min(total - 1, chunk_size - 1)]]}


def _locate_avi_index(target: str, path: str, total: int, chunk_size: int):
    head = fetch_range(target, path, 0, min(total - 1, 11))
    if len(head) < 12 or head[:4] != b"RIFF" or head[8:12] != b"AVI ":
        return None
    ranges: list[list[int]] = []
    h2 = fetch_range(target, path, 12, min(total - 1, 31))
    if len(h2) >= 12 and h2[:4] == b"LIST" and h2[8:12] == b"hdrl":
        hdrl_size = int.from_bytes(h2[4:8], "little")
        end = 12 + 8 + hdrl_size
        if 0 < hdrl_size and end <= total:
            ranges.append([0, end - 1])
    if not ranges:
        ranges.append([0, min(total - 1, chunk_size - 1)])
    tail_len = min(total, INDEX_HEAD_SAMPLE)
    tail_start = total - tail_len
    tail = fetch_range(target, path, tail_start, total - 1)
    i = tail.rfind(b"idx1")
    found = False
    if i >= 0 and i + 8 <= len(tail):
        idx_size = int.from_bytes(tail[i + 4:i + 8], "little")
        if idx_size >= 0 and idx_size % 16 == 0 and tail_start + i + 8 + idx_size <= total:
            idx_at = tail_start + i
            ranges.append([idx_at, idx_at + 8 + idx_size - 1])
            found = True
    if not found:
        ranges.append([max(0, total - chunk_size * INDEX_FALLBACK_TAIL_CHUNKS), total - 1])
    return {"kind": "avi", "label": "AVI hdrl 在头部、idx1 在尾部",
            "ranges": _merge_intervals(ranges)}


def _locate_ts_index(target: str, path: str, total: int, chunk_size: int):
    # MPEG-TS 没有全局索引，PAT/PMT 表周期重复；开头取一小段即可拿到起始解码信息
    return {"kind": "ts", "label": "MPEG-TS 无全局索引（仅起始信息）",
            "ranges": [[0, min(total - 1, min(chunk_size, 2 * 1024 * 1024) - 1)]]}


def _fallback_index_plan(total: int, chunk_size: int):
    """无法识别或解析失败：头部起始分块 + 末尾分块都先缓存（兼容任意头/尾索引）。"""
    ranges = [[0, min(total - 1, chunk_size - 1)]]
    tail_start = max(0, total - chunk_size * INDEX_FALLBACK_TAIL_CHUNKS)
    if tail_start > 0:
        ranges.append([tail_start, total - 1])
    return {"kind": "unknown", "label": "未识别容器（头部 + 尾部兜底）",
            "ranges": _merge_intervals(ranges)}


def _merge_intervals(ranges: list) -> list[list[int]]:
    out: list[list[int]] = []
    clean = []
    for r in ranges or []:
        try:
            s, e = int(r[0]), int(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if e >= s:
            clean.append((s, e))
    for s, e in sorted(clean):
        if out and s <= out[-1][1] + 1:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def locate_index_plan(target: str, path: str, total: int, headers: dict | None, chunk_size: int) -> dict:
    """在缓存开始前定位该视频的索引/头信息字节区间（拿 STRM 路径 + Content-Type 即可判断容器）。"""
    if total <= 0:
        return {"kind": "unknown", "label": "空文件", "ranges": []}
    kind = _container_family(path, headers)
    if not kind:
        kind = _sniff_container(target, path, total)
    locators = {
        "mp4": _locate_mp4_index,
        "mkv": _locate_mkv_index,
        "flv": _locate_flv_index,
        "avi": _locate_avi_index,
        "ts": _locate_ts_index,
    }
    plan = None
    fn = locators.get(kind)
    if fn is not None:
        try:
            plan = fn(target, path, total, chunk_size)
        except Exception as e:  # noqa
            log.warning("索引定位失败 kind=%s path=%s err=%s", kind, path[-60:], e)
            plan = None
    if not plan or not plan.get("ranges"):
        return _fallback_index_plan(total, chunk_size)
    fixed = []
    for s, e in plan["ranges"]:
        s = max(0, min(int(s), total - 1))
        e = max(s, min(int(e), total - 1))
        fixed.append([s, e])
    plan["ranges"] = _merge_intervals(fixed)
    return plan


def index_chunks_for_plan(plan: dict | None, total: int, chunk_size: int, n_chunks: int) -> list[int]:
    """把索引字节区间换算为需要优先缓存的分块编号（分块粒度 4MB）。"""
    if not plan or total <= 0 or n_chunks <= 0 or chunk_size <= 0:
        return []
    ids: set[int] = set()
    for r in plan.get("ranges") or []:
        try:
            s, e = int(r[0]), int(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        s = max(0, min(s, total - 1))
        e = max(s, min(e, total - 1))
        ci = min(n_chunks - 1, s // chunk_size)
        cj = min(n_chunks - 1, e // chunk_size)
        for i in range(ci, cj + 1):
            ids.add(i)
    return sorted(ids)


# --------------------------------------------------------------------------- helpers
def natkey(s: str):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", s)]


SEASON_EP_RE = re.compile(r"(?i)\bs(\d{1,3})\s*[._\-\s]?\s*e(?:p)?(\d{1,4})\b")
SEASON_DIR_RE = re.compile(r"(?i)(?:season\s*|s)(\d{1,3})(?:$|[^0-9])")
SEASON_CN_RE = re.compile(r"第\s*(\d{1,3})\s*季")


def parse_episode_num(fp: str) -> tuple[int, int] | None:
    """从 STRM/视频文件名解析 (季, 集)，兼容 S01E02 / S1E2 / E02 / 第02集 / 02-标题 等命名。
    文件名未带季号时从父目录名（Season 01 / S01 / 第1季）推断，默认第 1 季。
    """
    base = os.path.splitext(os.path.basename(fp))[0]
    m = SEASON_EP_RE.search(base)
    if m:
        return int(m.group(1)), int(m.group(2))
    ep = None
    m = re.search(r"(?i)(?:^|[^a-z0-9])(?:e(?:p)?|第)\s*(\d{1,4})\s*(?:集|话|期)?(?:$|[^0-9])", base)
    if m:
        ep = int(m.group(1))
    else:
        m = re.match(r"^(\d{1,4})(?:[._\-\s]|$)", base)
        if m:
            ep = int(m.group(1))
    if ep is None:
        return None
    parent = os.path.basename(os.path.dirname(fp))
    sm = SEASON_DIR_RE.search(parent) or SEASON_CN_RE.search(parent)
    return (int(sm.group(1)) if sm else 1), ep


# 展示名解析：路径 -> 「剧名 S01E02」或电影名（仅影响界面显示，不改动磁盘路径与缓存映射）
_DISPLAY_EP_RE = re.compile(r"(?i)(?<![a-z0-9])s(\d{1,3})\s*[._\-\s]?\s*e(?:p)?(\d{1,4})(?![0-9])")
_DISPLAY_EP_NUM_RE = re.compile(r"(?i)(?<![a-z0-9])(?:e(?:p)?|第)\s*(\d{1,4})\s*(?:集|话|期)?(?![0-9])")
_DISPLAY_SEASON_DIR_RE = re.compile(r"(?i)(?:season[._\-\s]*|s[._\-\s]*)(\d{1,3})(?:$|[^0-9])")
_DISPLAY_TECH_RE = re.compile(r"(?i)(?:\b\d{3,4}p\b|web-?dl|blu-?ray|bdrip|brrip|remux|hdr10?|dolby|ddp\d|dts|x26[45]|h\.?26[45]|hevc|atmos)")
_DISPLAY_YEAR_SUFFIX_RE = re.compile(r"\s*[\(（\[]\s*(?:19|20)\d{2}\s*[\)）\]]\s*$")
_DISPLAY_TAGGED_TITLE_RE = re.compile(r"^(.*?)\s+(S\d{1,3}E\d{1,4})$", re.I)


def _display_series_year(rel: str) -> str:
    """取季目录上一级剧集目录名里的年份后缀（如「谷雨 (2026)」->「 (2026)」）。"""
    parts = safe_rel_path(rel).split("/")
    for i in range(len(parts) - 1):
        if _DISPLAY_SEASON_DIR_RE.search(parts[i]) or SEASON_CN_RE.search(parts[i]):
            if i > 0:
                m = _DISPLAY_YEAR_SUFFIX_RE.search(parts[i - 1].strip())
                if m:
                    return m.group(0)
            break
    return ""


def _normalize_display_title(title: str, year: str = "") -> str:
    """统一剧集显示名：按剧集目录年份补齐/规范年份后缀，避免同一剧集有的带年份有的不带。"""
    m = _DISPLAY_TAGGED_TITLE_RE.match(str(title or "").strip())
    if not m:
        return str(title or "")
    series = _DISPLAY_YEAR_SUFFIX_RE.sub("", m.group(1)).rstrip(" -_.·")
    if year:
        series = f"{series}{year}".strip()
    tag = re.sub(r"(?i)^s(\d{1,3})e(\d{1,4})$", lambda x: f"S{int(x.group(1)):02d}E{int(x.group(2)):02d}", m.group(2))
    return f"{series} {tag}" if series else tag


def _display_episode(rel: str) -> tuple[int, int] | None:
    base = os.path.splitext(os.path.basename(rel))[0].strip()
    if re.fullmatch(r"(?:19|20)\d{2}", base):
        return None  # 4 位年份（如 2012.mp4）按电影处理
    m = _DISPLAY_EP_RE.search(base)
    if m:
        season, ep = int(m.group(1)), int(m.group(2))
        if 1 <= season <= 99 and 1 <= ep <= 999:
            return season, ep
    ep = parse_episode_num(rel)
    if ep and 1 <= ep[0] <= 99 and 1 <= ep[1] <= 999 and not re.fullmatch(r"(?:19|20)\d{2}", base):
        return ep
    return None


def _title_key(rel: str) -> str:
    return os.path.splitext(safe_rel_path(rel))[0].lower()


def display_title(rel: str, title_map: dict | None = None) -> str:
    """把缓存/STRM 相对路径转成可读标题：剧集为「剧名 SXXEXX」，电影为「片名」。

    优先使用媒体库反代解析出的官方标题；否则从季目录/文件名推断，覆盖全部条目。
    """
    s = safe_rel_path(rel)
    if not s:
        return ""
    year = _display_series_year(s)
    if title_map:
        hit = title_map.get(_title_key(s))
        if hit:
            return _normalize_display_title(hit, year)
    parts = s.split("/")
    stem = os.path.splitext(parts[-1])[0].strip()
    ep = _display_episode(s)
    if ep is None:
        # 电影常见命名：目录是片名，文件是压制参数串（如 2160p.WEB-DL.H.265）
        if _DISPLAY_TECH_RE.search(stem) and len(parts) >= 2:
            return parts[-2].strip() or stem
        return stem or parts[-1]
    # 季目录（Season 01 / S01 / 第1季）的上一级通常就是剧集目录名
    season_idx = -1
    for i in range(len(parts) - 1):
        if _DISPLAY_SEASON_DIR_RE.search(parts[i]) or SEASON_CN_RE.search(parts[i]):
            season_idx = i
            break
    series = parts[season_idx - 1].strip() if season_idx > 0 else ""
    if not series:
        # 没有季目录时，从文件名剥离 SXXEXX / EXX / 第XX集 等标记，剩余部分即剧名
        clean = _DISPLAY_EP_RE.sub(" ", stem)
        clean = _DISPLAY_EP_NUM_RE.sub(" ", clean)
        clean = re.sub(r"[\s._\-]+", " ", clean).strip(" -_.[]()")
        if clean and not clean.isdigit() and clean.lower() != stem.lower():
            series = clean
        elif len(parts) >= 2:
            series = parts[-2].strip()
    tag = f"S{ep[0]:02d}E{ep[1]:02d}"
    return _normalize_display_title(f"{series} {tag}" if series else tag, year)


def media_library_title(data: dict) -> str:
    """从 Emby / Jellyfin / 飞牛影视的 /Items/{id} 响应提取官方标题。"""
    if not isinstance(data, dict):
        return ""
    name = str(data.get("Name") or "").strip()
    if str(data.get("Type") or "").lower() == "episode":
        series = str(data.get("SeriesName") or "").strip() or name
        try:
            season = int(data.get("SeasonNumber") or 1)
            index = int(data.get("IndexNumber") or 0)
        except (TypeError, ValueError):
            return series
        return f"{series} S{season:02d}E{index:02d}" if index > 0 else series
    return name


def season_dir_key(path: str):
    name = os.path.basename(path)
    sm = SEASON_DIR_RE.search(name) or SEASON_CN_RE.search(name)
    return (0, int(sm.group(1)), natkey(name)) if sm else (1, 0, natkey(name))


def parse_range_header(value: str, total: int):
    """Return (start, end) inclusive or None if unsatisfiable / malformed."""
    if not value:
        return 0, total - 1
    m = re.match(r"\s*bytes\s*=\s*(\d*)\s*-\s*(\d*)", value)
    if not m:
        return None
    a, b = m.group(1), m.group(2)
    if a == "" and b == "":
        return None
    if a == "":
        n = int(b)
        if n <= 0:
            return None
        start = max(0, total - n)
        end = total - 1
    else:
        start = int(a)
        end = int(b) if b != "" else total - 1
    if start >= total or end < start:
        return None
    end = min(end, total - 1)
    return start, end


def cache_key(target: str, path: str) -> str:
    return hashlib.sha1(f"{target}|{path}".encode("utf-8")).hexdigest()[:16]


def content_disposition_filename(value: str | None) -> str:
    """从 Content-Disposition 响应头解析文件名（支持 filename* 与 filename）。"""
    if not value:
        return ""
    m = re.search(r"(?i)filename\*\s*=\s*([^']*)'[^']*'([^;]+)", value)
    if m:
        charset = (m.group(1) or "utf-8").strip() or "utf-8"
        raw = m.group(2).strip().strip('"')
        try:
            return unquote(raw, encoding=charset, errors="replace")
        except Exception:
            return unquote(raw)
    m = re.search(r'(?i)filename\s*=\s*"([^"]+)"', value) or re.search(r"(?i)filename\s*=\s*([^;]+)", value)
    if m:
        raw = m.group(1).strip().strip('"')
        try:
            return unquote(raw)
        except Exception:
            return raw
    return ""


def video_extension(path: str, headers: dict | None = None) -> str:
    """真实视频扩展名：优先取 URL 文件名后缀，其次按 Content-Type 推断。"""
    url_path = unquote(urlsplit(path).path)
    ext = os.path.splitext(os.path.basename(url_path))[1].lower()
    if re.fullmatch(r"\.[a-z0-9]{2,5}", ext):
        return ext
    ct = ""
    for k, v in (headers or {}).items():
        if k.lower() == "content-type" and v:
            ct = str(v).split(";", 1)[0].strip().lower()
            break
    return EXT_BY_CONTENT_TYPE.get(ct, ".mp4")


def safe_rel_path(rel: str) -> str:
    parts = []
    for part in str(rel).replace("\\", "/").split("/"):
        part = part.strip()
        if not part or part in (".", ".."):
            continue
        parts.append(part)
    return "/".join(parts)


def entry_disk_bytes(ent: "CacheEntry") -> int:
    """实际占用的磁盘字节数（稀疏文件只统计已写入分块占用的块，不按文件完整大小计算）。"""
    total = 0
    for fp in (ent.data_path, ent.sidecar_path):
        try:
            st = os.stat(fp)
        except OSError:
            continue
        blocks = getattr(st, "st_blocks", None)
        total += int(blocks) * 512 if blocks is not None else int(st.st_size)
    return total


def client_addr(handler) -> str:
    return handler.client_address[0] if handler.client_address else "-"


# Known player signatures -> display names. Checked in order (specific before generic).
_PLAYER_PATTERNS = [
    (re.compile(r"infuse", re.I), "Infuse"),
    (re.compile(r"vidhub", re.I), "VidHub"),
    (re.compile(r"sen\s*player", re.I), "SenPlayer"),
    (re.compile(r"fileball", re.I), "Fileball"),
    (re.compile(r"nplayer", re.I), "nPlayer"),
    (re.compile(r"iina", re.I), "IINA"),
    (re.compile(r"potplayer", re.I), "PotPlayer"),
    (re.compile(r"mx\s*player", re.I), "MX Player"),
    (re.compile(r"exoplayer|exo/", re.I), "ExoPlayer"),
    (re.compile(r"kodi|xbmc", re.I), "Kodi"),
    (re.compile(r"vlc", re.I), "VLC"),
    (re.compile(r"lampa", re.I), "Lampa"),
    (re.compile(r"emby", re.I), "Emby"),
    (re.compile(r"jellyfin", re.I), "Jellyfin"),
    (re.compile(r"plex", re.I), "Plex"),
    (re.compile(r"mpv", re.I), "mpv"),
    (re.compile(r"applecoremedia|cfnetwork", re.I), "Apple 播放器"),
    (re.compile(r"lavf|ffmpeg", re.I), "FFmpeg"),
    (re.compile(r"edg/", re.I), "Edge"),
    (re.compile(r"firefox|fxios", re.I), "Firefox"),
    (re.compile(r"chrome|crios", re.I), "Chrome"),
    (re.compile(r"safari", re.I), "Safari"),
    (re.compile(r"okhttp", re.I), "OkHttp 客户端"),
    (re.compile(r"dalvik", re.I), "Android 客户端"),
    (re.compile(r"python-requests|python-urllib|python", re.I), "Python 客户端"),
    (re.compile(r"curl", re.I), "curl"),
]


def detect_player(ua: str) -> str:
    """Best-effort player/browser name from User-Agent; empty string when unknown."""
    ua = (ua or "").strip()
    if not ua:
        return ""
    for pat, name in _PLAYER_PATTERNS:
        if pat.search(ua):
            return name
    return ""


# --------------------------------------------------------------------------- STRM index
def _read_strm_line(fp: str) -> str:
    try:
        with open(fp, "r", encoding="utf-8", errors="ignore") as f:
            for raw in f:
                raw = raw.strip()
                if raw:
                    return raw
    except OSError:
        pass
    return ""


class StrmIndex:
    def __init__(self, root: str):
        self.root = root
        self.lock = threading.Lock()
        self.refresh_lock = threading.Lock()
        self.url_to_strm: dict[str, str] = {}
        self.strm_to_url: dict[str, str] = {}
        self.strm_to_port: dict[str, int] = {}
        self.unquote_to_strm: dict[str, str] = {}
        self.rel_to_fp: dict[str, str] = {}
        self.stem_to_fp: dict[str, str] = {}
        self.last_refresh = 0.0

    def refresh(self):
        with self.refresh_lock:
            t0 = time.time()
            url_to_strm, strm_to_url, uq = {}, {}, {}
            strm_to_port, rel_to_fp, stem_to_fp = {}, {}, {}
            files: list[str] = []
            if os.path.isdir(self.root):
                for dirpath, _dirnames, filenames in os.walk(self.root):
                    for fn in filenames:
                        if fn.lower().endswith(".strm"):
                            files.append(os.path.join(dirpath, fn))
            for fp in files:
                try:
                    rel = os.path.relpath(fp, self.root).replace("\\", "/")
                except ValueError:
                    continue
                rel_to_fp[rel] = fp
                stem = os.path.splitext(os.path.basename(fp))[0].strip().lower()
                if stem:
                    stem_to_fp.setdefault(stem, fp)
            lines: list[str] = []
            if files:
                # 网络挂载（SMB/NFS）单文件读取延迟高，并发读取显著加快扫描
                workers = min(32, len(files))
                with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="strm-scan") as ex:
                    lines = list(ex.map(_read_strm_line, files))
            for fp, line in zip(files, lines):
                if not line:
                    continue
                try:
                    u = urlsplit(line)
                    path = u.path
                except ValueError:
                    continue
                if not path:
                    continue
                url_to_strm[path] = fp
                uq[unquote(path)] = fp
                strm_to_url[fp] = path
                if u.port:
                    strm_to_port[fp] = u.port
            with self.lock:
                old_rel_to_fp = dict(self.rel_to_fp)
                old_strm_to_url = dict(self.strm_to_url)
                old_url_to_strm = dict(self.url_to_strm)
                new_rels, old_rels = set(rel_to_fp), set(old_rel_to_fp)
                added = sorted(new_rels - old_rels)
                removed = sorted(old_rels - new_rels)
                changed = sorted(
                    r for r in (new_rels & old_rels)
                    if old_strm_to_url.get(old_rel_to_fp[r]) != strm_to_url.get(rel_to_fp[r])
                )
                removed_urls: set[str] = set()
                for r in removed + changed:
                    u = old_strm_to_url.get(old_rel_to_fp[r], "")
                    if u:
                        removed_urls.add(u)
                for u, fp in old_url_to_strm.items():
                    if u not in url_to_strm and fp not in set(strm_to_url):
                        removed_urls.add(u)
                self.url_to_strm = url_to_strm
                self.strm_to_url = strm_to_url
                self.strm_to_port = strm_to_port
                self.unquote_to_strm = uq
                self.rel_to_fp = rel_to_fp
                self.stem_to_fp = stem_to_fp
                self.last_refresh = time.time()
            diff = {
                "added": added + changed,
                "removed": removed + changed,
                "removed_urls": sorted(removed_urls),
            }
            log.info("STRM 索引已刷新: %d 条，新增 %d，删除 %d，变更 %d，用时 %.2fs，目录 %s",
                     len(url_to_strm), len(added), len(removed), len(changed), time.time() - t0, self.root)
            return diff

    def maybe_refresh(self, auto: bool = True, interval_sec: float | None = None):
        if not auto:
            return
        limit = INDEX_REFRESH_SEC if interval_sec is None else float(interval_sec)
        if limit <= 0:
            return
        if time.time() - self.last_refresh > limit:
            self.refresh()

    def lookup(self, raw_path: str):
        with self.lock:
            fp = self.url_to_strm.get(raw_path)
            if fp:
                return fp
            return self.unquote_to_strm.get(unquote(raw_path))

    def url_for(self, strm_path: str):
        with self.lock:
            return self.strm_to_url.get(strm_path)

    def port_for(self, strm_path: str) -> int:
        with self.lock:
            return int(self.strm_to_port.get(strm_path) or 0)

    def fp_for_rel(self, rel: str) -> str | None:
        """按相对索引根目录的路径查找 STRM 文件的真实索引路径（兼容符号链接根目录）。"""
        with self.lock:
            return self.rel_to_fp.get(rel)

    def rel_snapshot(self) -> list[str]:
        """当前索引中所有 .strm 相对路径（供手动预缓存浏览目录使用）。"""
        with self.lock:
            return list(self.rel_to_fp.keys())

    def rel_for(self, raw_path: str) -> str | None:
        """返回播放地址对应 STRM 文件相对索引根目录的路径（如 影视库/剧集/示例剧集/S01E01.strm）。"""
        fp = self.lookup(raw_path)
        if not fp:
            return None
        return self._rel_of(fp)

    def _rel_of(self, fp: str) -> str | None:
        try:
            rel = os.path.relpath(fp, self.root)
        except ValueError:
            return None
        rel = rel.replace("\\", "/")
        if rel.startswith("../") or rel == "..":
            return None
        return rel

    def rel_for_filename(self, name: str) -> str | None:
        """按视频文件名（如 示例剧集 - S01E02.mkv）匹配索引里的 STRM 文件相对路径。"""
        base = os.path.basename(unquote(name or ""))
        stem = os.path.splitext(base)[0].strip().lower()
        if not stem:
            return None
        with self.lock:
            fp = self.stem_to_fp.get(stem)
        if not fp:
            return None
        return self._rel_of(fp)

    def fp_for_any_path(self, raw_path: str) -> str | None:
        """把媒体服务器返回的绝对路径（如 /strm/影视库/剧集/示例剧集/...）匹配为索引中的 STRM 文件。
        兼容 NAS 路径前缀与本地挂载点不同的情况，按路径后缀匹配。"""
        if not raw_path:
            return None
        norm = str(raw_path).replace("\\", "/").strip("/")
        parts = [x for x in norm.split("/") if x]
        with self.lock:
            for i in range(len(parts)):
                cand = "/".join(parts[i:])
                fp = self.rel_to_fp.get(cand)
                if fp:
                    return fp
        return None

    def next_episode_url(self, raw_path: str):
        """Resolve the next episode's URL path for a given play URL path.
        按解析出的 (季, 集) 排序，兼容同目录混用不同命名前缀（如 S01E03.strm 与 剧名 - S01E02.strm）；
        同季无更大集号时按季号进入下一季第一集。
        """
        fp = self.lookup(raw_path)
        if not fp:
            return None, None
        season_dir = os.path.dirname(fp)
        siblings = []
        try:
            for fn in os.listdir(season_dir):
                if fn.lower().endswith(".strm"):
                    siblings.append(os.path.join(season_dir, fn))
        except OSError:
            return None, None

        def ep_sort_key(p: str):
            ep = parse_episode_num(p)
            nk = natkey(os.path.basename(p))
            return (0, ep[0], ep[1], nk) if ep else (1, 0, 0, nk)

        siblings.sort(key=ep_sort_key)
        try:
            idx = siblings.index(fp)
        except ValueError:
            return None, None
        cur = parse_episode_num(fp)
        if cur is not None:
            for nxt in siblings[idx + 1:]:
                nep = parse_episode_num(nxt)
                if nep is None or nep > cur:
                    return self.url_for(nxt), nxt
        elif idx + 1 < len(siblings):
            nxt = siblings[idx + 1]
            return self.url_for(nxt), nxt

        # cross season: series_dir / Season XX / ...
        if not re.search(r"(season|s\d+|第.*季|季)", os.path.basename(season_dir), re.I):
            return None, None
        series_dir = os.path.dirname(season_dir)
        try:
            season_dirs = [
                os.path.join(series_dir, d)
                for d in os.listdir(series_dir)
                if os.path.isdir(os.path.join(series_dir, d))
            ]
        except OSError:
            return None, None
        season_dirs.sort(key=season_dir_key)
        try:
            s_idx = season_dirs.index(season_dir)
        except ValueError:
            return None, None
        for nd in season_dirs[s_idx + 1:]:
            nk = season_dir_key(nd)
            if cur is not None and nk[0] == 0 and nk[1] <= cur[0]:
                continue
            try:
                files = [os.path.join(nd, f) for f in os.listdir(nd) if f.lower().endswith(".strm")]
            except OSError:
                continue
            files.sort(key=ep_sort_key)
            if files:
                return self.url_for(files[0]), files[0]
        return None, None


# --------------------------------------------------------------------------- cache entry
class CacheEntry:
    def __init__(self, key: str, target: str, path: str, rel_path: str, total: int, chunk_size: int,
                 headers: dict, directory: str, kind: str = "prefetch"):
        self.key = key
        self.target = target
        self.path = path
        self.kind = kind  # prefetch（长期缓存）| playing（正在播放缓存，停止播放后转为长期保留）
        self.rel_path = safe_rel_path(rel_path) or (key + ".mp4")
        self.total = total
        self.chunk_size = chunk_size
        self.n_chunks = (total + chunk_size - 1) // chunk_size if total > 0 else 0
        self.ready = bytearray(self.n_chunks)
        self.headers = {k: v for k, v in headers.items() if k in KEEP_UPSTREAM_HEADERS and v}
        self.directory = directory
        self.data_path = os.path.join(directory, self.rel_path)
        self.meta_dir = META_DIR
        self.meta_path = os.path.join(self.meta_dir, key + ".json")
        # 索引/远端分块暂存文件（放在应用数据目录，不出现在缓存共享目录）：
        # 部分缓存时主视频文件只保留连续前缀，逻辑大小≈已缓存大小，避免稀疏文件被
        # Mac/SMB 等按整集大小显示为占满空间；完整缓存后再合并回主文件。
        self.sidecar_path = os.path.join(self.meta_dir, key + ".idx")
        self.sidecar_chunks: set[int] = set()
        self.status = "prefetching" if kind == "prefetch" else "playing"  # prefetching | ready | complete | failed | playing
        self.created = time.time()
        self.last_access = time.time()
        self.last_stream_ts = 0.0
        self.stop = threading.Event()
        self.bytes_done = 0
        self.readers = 0
        self.meta_lock = threading.Lock()
        self.write_lock = threading.RLock()
        self.written: list[list[int]] = []  # 已写入磁盘的字节区间（合并后）
        self.inflight: dict[int, threading.Event] = {}  # 正在回源下载的分块：cid -> 完成事件
        self.speed_samples: list[tuple[float, int]] = []  # 最近写入采样：(时间戳, bytes_done)，用于实时速度
        self.trigger_reason = ""
        self.goal_bytes = 0  # 手动预缓存的目标字节数；0 表示按配置的预取时长阈值自动计算
        self.manual = False  # 是否为手动预缓存任务产生的条目
        self.failed_reason = ""
        self.failed_chunks = 0
        self.last_meta_save = 0.0
        self.removed = False  # 缓存条目已被删除/清空，后台线程不再写元数据
        # 索引/头信息定位结果：{"kind","label","ranges":[[start,end]],...}，持久化便于续传复用
        self.index_plan: dict | None = None

    def mark_written(self, off: int, length: int):
        """记录 [off, off+length) 已写入磁盘，合并区间并更新就绪分块。"""
        if length <= 0 or self.total <= 0:
            return
        off = max(0, off)
        end = min(self.total, off + length)
        if end <= off:
            return
        with self.write_lock:
            prev_done = self.bytes_done
            out: list[list[int]] = []
            placed = False
            for s, e in self.written:
                if e < off:
                    out.append([s, e])
                elif end < s:
                    if not placed:
                        out.append([off, end])
                        placed = True
                    out.append([s, e])
                else:
                    off = min(off, s)
                    end = max(end, e)
            if not placed:
                out.append([off, end])
            self.written = out
            self.bytes_done = sum(min(e, self.total) - max(s, 0) for s, e in out)
            cs = self.chunk_size
            first_c = max(0, off // cs)
            last_c = min(self.n_chunks - 1, (end - 1) // cs)
            for ci in range(first_c, last_c + 1):
                if self.ready[ci]:
                    continue
                cstart = ci * cs
                cend = min(self.total, cstart + cs)
                for s, e in out:
                    if s <= cstart and e >= cend:
                        self.ready[ci] = 1
                        break
            if self.bytes_done > prev_done:
                now = time.time()
                self.speed_samples.append((now, self.bytes_done))
                while self.speed_samples and self.speed_samples[0][0] < now - 8.0:
                    self.speed_samples.pop(0)

    def current_speed(self, now: float | None = None) -> float:
        """最近写入缓存的实时速度（字节/秒）；超过 3 秒无新写入视为 0。"""
        now = time.time() if now is None else now
        with self.write_lock:
            samples = self.speed_samples
            if not samples:
                return 0.0
            last_ts, last_b = samples[-1]
            if now - last_ts > 3.0:
                return 0.0
            first_ts, first_b = samples[0]
            for ts, b in samples:
                if ts >= now - 5.0:
                    first_ts, first_b = ts, b
                    break
            dt = last_ts - first_ts
            if dt < 0.3 and len(samples) >= 2:
                first_ts, first_b = samples[0]
                dt = last_ts - first_ts
            if dt < 0.05:
                return 0.0
            return max(0.0, (last_b - first_b) / dt)

    def rebuild_ready(self):
        """根据已写入区间重建就绪分块位图。"""
        with self.write_lock:
            self.ready = bytearray(self.n_chunks)
            cs = self.chunk_size
            for s, e in self.written:
                first_c = max(0, s // cs)
                last_c = min(self.n_chunks - 1, (max(s, e - 1)) // cs)
                for ci in range(first_c, last_c + 1):
                    cstart = ci * cs
                    cend = min(self.total, cstart + cs)
                    if s <= cstart and e >= cend:
                        self.ready[ci] = 1
            self.bytes_done = sum(min(e, self.total) - max(s, 0) for s, e in self.written)

    def main_written_ranges(self) -> list[tuple[int, int]]:
        """已写入区间中实际落在主缓存文件里的部分（排除暂存在 sidecar 的索引分块）。"""
        cs = self.chunk_size
        if cs <= 0:
            return []
        with self.write_lock:
            side = set(self.sidecar_chunks)
            wr = [(int(s), int(e)) for s, e in self.written]
        out: list[tuple[int, int]] = []
        for s, e in wr:
            lo = s
            while lo < e:
                cid = lo // cs
                cend = min(e, (cid + 1) * cs)
                if cid not in side:
                    out.append((lo, cend))
                lo = cend
        return out

    def main_end(self) -> int:
        """主缓存文件应有的逻辑末尾（不把远端索引分块算进去）。"""
        rs = self.main_written_ranges()
        return max((e for _s, e in rs), default=0)

    def materialize_sidecar(self) -> bool:
        """缓存完整后把 sidecar 里的索引分块合并回主缓存文件，使文件成为完整连续视频。"""
        with self.write_lock:
            chunks = set(self.sidecar_chunks)
        if not chunks:
            return True
        if not os.path.isfile(self.sidecar_path):
            with self.write_lock:
                self.sidecar_chunks.clear()
            return False
        mfd = sfd = -1
        try:
            mfd = os.open(self.data_path, os.O_RDWR | os.O_CREAT, 0o644)
            sfd = os.open(self.sidecar_path, os.O_RDONLY)
            cs = self.chunk_size
            for cid in sorted(chunks):
                cstart = cid * cs
                cend = min(self.total, cstart + cs)
                off = cstart
                while off < cend:
                    want = min(1024 * 1024, cend - off)
                    buf = os.pread(sfd, want, off)
                    if not buf:
                        break
                    done = 0
                    while done < len(buf):
                        done += os.pwrite(mfd, buf[done:], off + done)
                    off += len(buf)
            try:
                if os.fstat(mfd).st_size > self.total:
                    os.ftruncate(mfd, self.total)
            except OSError:
                pass
        except OSError as e:
            log.warning("合并索引分块失败 %s: %s", self.rel_path, e)
            return False
        finally:
            for fd0 in (sfd, mfd):
                if fd0 >= 0:
                    try:
                        os.close(fd0)
                    except OSError:
                        pass
        try:
            os.unlink(self.sidecar_path)
        except OSError:
            pass
        with self.write_lock:
            self.sidecar_chunks.clear()
        return True

    def save_meta(self, complete: bool):
        if self.removed:
            return
        if complete:
            # 完整缓存：先把暂存的索引分块合并回主文件，再写完成标记
            self.materialize_sidecar()
        if not os.path.isfile(self.data_path):
            # 缓存视频文件已被用户手动删除：丢弃旧元数据，下次用到时作为新任务重新拉取
            self.removed = True
            for fp0 in (self.meta_path, self.sidecar_path):
                try:
                    os.unlink(fp0)
                except OSError:
                    pass
            return
        with self.write_lock:
            written = [list(x) for x in self.written]
        meta = {
            "path": self.path,
            "target": self.target,
            "key": self.key,
            "rel_path": self.rel_path,
            "kind": self.kind,
            "total": self.total,
            "chunk_size": self.chunk_size,
            "n_chunks": self.n_chunks,
            "headers": self.headers,
            "written": written,
            "sidecar_chunks": sorted(int(c) for c in self.sidecar_chunks),
            "complete": complete,
            "status": self.status,
            "goal_bytes": int(self.goal_bytes or 0),
            "manual": bool(self.manual),
            "trigger_reason": self.trigger_reason,
            "failed_reason": self.failed_reason,
            "index_plan": self.index_plan if isinstance(self.index_plan, dict) else None,
            "created": self.created,
            "updated": time.time(),
        }
        tmp = self.meta_path + ".tmp"
        with self.meta_lock:
            try:
                os.makedirs(self.meta_dir, exist_ok=True)
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(meta, f)
                os.replace(tmp, self.meta_path)
            except OSError as e:
                log.warning("写入缓存元数据失败 %s: %s", self.meta_path, e)


# --------------------------------------------------------------------------- engine
class Engine:
    def __init__(self, hub: "Hub"):
        self.hub = hub
        self.lock = threading.RLock()
        self.dir_lock = threading.RLock()
        self.cache: dict[str, CacheEntry] = {}
        self.play: dict[str, dict] = {}
        self.triggered: set[str] = set()
        self.backoff: dict[str, float] = {}
        self.durations: dict[str, float] = {}
        self.duration_pending: set[str] = set()
        self.duration_failed: set[str] = set()
        self.stream_seq = 0
        self.dir = os.path.normpath(hub.cfg["cache"]["dir"])
        self.index = StrmIndex(hub.cfg["cache"]["strm_root"])
        # 媒体库反向代理会话状态（认证信息 + itemId 解析缓存），协议适配在 media_proxy.py
        self.proxy_state = media_proxy.ProxyState()
        # 客户端上报的真实播放进度（key -> {sec, ts, paused, stopped}），优先于本地时钟
        self.reports: dict[str, dict] = {}
        self._report_log: dict[str, tuple] = {}
        # 手动预缓存任务（按顺序缓存指定文件夹/STRM 文件的全部/百分比/分钟数），持久化到缓存目录
        self.jobs_lock = threading.RLock()
        self.manual_tasks: list[dict] = []
        # 排队中的手动任务后台探测文件大小，等待阶段也能显示大小
        self._probe_q: queue.Queue = queue.Queue()
        self._probing_ids: set[str] = set()
        self._probe_workers_started = False
        # 标记为「不自动删除」的文件夹或文件相对路径（文件夹对其下所有文件生效）
        self.protected_paths: set[str] = set()
        self._load_protected()
        self.shutting_down = False
        self._job_seq = 0

    # ---- 媒体库反向代理（Emby / Jellyfin / 飞牛影视）与 STRM 缓存的衔接
    def remember_proxy_auth(self, target: str, handler):
        """记住客户端访问媒体库时的认证头与 UserId，供服务端解析 itemId→STRM 路径。"""
        self.proxy_state.remember_auth(target, handler.headers, handler.path)

    def _proxy_get_json(self, target: str, path: str, info: dict):
        conn = resp = None
        try:
            hdrs = media_proxy.api_headers(info, APP_VERSION)
            conn, resp = open_upstream(target, "GET", path, hdrs, 6.0)
            if conn is None or resp is None or resp.status != 200:
                return None
            raw = resp.read(4 * 1024 * 1024)
            return json.loads(raw.decode("utf-8", "replace"))
        except Exception:
            return None
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _strm_target_for_path(self, url_path: str, proxy: dict) -> str:
        """为媒体库解析出的 STRM 播放地址找到对应的 STRM 转发路由目标。"""
        if not url_path.startswith(self.hub.cfg["cache"]["play_prefix"]):
            return ""
        for r in self.hub.cfg.get("routes", []):
            if not (r.get("enabled") and r.get("cache_play") and r.get("target")):
                continue
            if r.get("listen") == proxy.get("listen"):
                continue
            return r["target"]
        return ""

    def resolve_proxy_stream(self, target: str, item_id: str, proxy: dict):
        """把媒体库播放流（/emby/Videos/{itemId}/stream）解析为底层 STRM 播放地址与网关目标。
        返回 (strm_target, strm_url_path, strm_file_path)；媒体库本地磁盘文件等不在 STRM 索引中的
        条目返回 None，并缓存负结果避免重复查询与刷新索引。"""
        hit = self.proxy_state.get_item(target, item_id)
        if hit is not None:
            return hit if hit[0] else None
        info = self.proxy_state.auth_for(target)
        uid = str(info.get("user_id") or "")
        if not uid or not (info.get("auth") or info.get("token")):
            return None
        data = self._proxy_get_json(target, f"/emby/Users/{uid}/Items/{item_id}", info)
        if not isinstance(data, dict):
            return None
        vol_path = ""
        for s in data.get("MediaSources") or []:
            if isinstance(s, dict) and s.get("Path"):
                vol_path = str(s["Path"])
                break
        if not vol_path:
            vol_path = str(data.get("Path") or "")
        if not vol_path:
            return None
        idx = self.index
        self._maybe_refresh_index()
        fp = idx.fp_for_any_path(vol_path)
        if not fp and self._strm_refresh_sec() > 0 and time.time() - idx.last_refresh > 5:
            self._refresh_index_apply()
            fp = idx.fp_for_any_path(vol_path)
        if not fp:
            # 媒体库自己的本地文件（如本地磁盘媒体）：不在 STRM/云盘索引里，不走缓存，直接透传
            self.proxy_state.put_item(target, item_id, ("", "", ""))
            log.info("媒体库条目为本地文件，直接透传: item=%s", item_id[:8])
            return None
        url_path = idx.url_for(fp)
        if not url_path:
            return None
        # 记录媒体库官方标题，供任务/缓存列表显示「电影名」或「剧名 SXXEXX」
        title = media_library_title(data)
        if title:
            rel = idx._rel_of(fp)
            if rel:
                self.proxy_state.put_title(_title_key(rel), title)
        strm_target = self._strm_target_for_path(url_path, proxy)
        if not strm_target:
            return None
        res = (strm_target, url_path, fp)
        self.proxy_state.put_item(target, item_id, res)
        log.info("媒体库解析播放地址: item=%s -> %s", item_id[:8], os.path.basename(unquote(url_path))[-60:])
        return res

    def proxy_progress(self, target: str, path: str, body: bytes, proxy: dict):
        """记录媒体库客户端上报的真实播放进度（PositionTicks）。

        播放器（网易爆米花、飞牛播放器等）在播放时会周期性上报实际播放位置；用它校正
        StrmCache 的播放进度，避免把播放器的缓冲/预读（或整集提前缓存）当成播放进度。
        """
        rep = media_proxy.parse_progress(path, body)
        if rep is None:
            return
        item_id = rep["item_id"]
        hit = self.proxy_state.get_item(target, item_id)
        if hit is not None and not hit[0]:
            # 本地磁盘等非 STRM 媒体直接透传，不跟踪播放进度与预取
            return
        if not hit:
            hit = self.resolve_proxy_stream(target, item_id, proxy)
        if not hit:
            return
        strm_target, url_path, _fp = hit
        key = cache_key(strm_target, url_path)
        now = time.time()
        fire = None
        with self.lock:
            prev = self.reports.get(key) or {}
            sec = rep["sec"] if rep["sec"] is not None else prev.get("sec")
            if sec is None:
                return
            self.reports[key] = {"sec": float(sec), "ts": now, "paused": rep["paused"], "stopped": rep["stopped"]}
            st = self.play.get(key)
            if st is not None:
                total = float(st.get("total", 0) or 0)
                st["position"] = self._clock_position(key, st, now)
                if total > 0:
                    st["ratio"] = round(st["position"] / total, 4)
                fire = self._check_trigger_locked(key, st)
        if fire:
            self._trigger_next(*fire)
        self._log_report(key, item_id, float(sec), rep["paused"], rep["stopped"])

    def _log_report(self, key: str, item_id: str, sec: float, paused: bool, stopped: bool):
        now = time.time()
        last = self._report_log.get(key)
        if last and last[0] == paused and last[1] == stopped and now - last[2] < 60.0:
            return
        self._report_log[key] = (paused, stopped, now)
        if stopped:
            log.info("媒体库进度上报: item=%s 停止 pos=%.1fs", item_id[:8], sec)
        else:
            log.info("媒体库进度上报: item=%s pos=%.1fs paused=%s", item_id[:8], sec, paused)

    # ---- lifecycle
    def start(self):
        try:
            os.makedirs(self.dir, exist_ok=True)
        except OSError as e:
            log.error("无法创建缓存目录 %s: %s", self.dir, e)
        self._migrate_json_to_data_dir(self.dir)
        self.index.refresh()
        self._load_existing(self.dir)
        self._load_manual_jobs()
        threading.Thread(target=self._cleanup_loop, name="cleanup", daemon=True).start()

    def _migrate_json_to_data_dir(self, directory: str):
        """将旧版放在缓存目录下的 .meta/*.json 与 .manual_jobs.json 迁移到应用 data 目录。"""
        try:
            os.makedirs(META_DIR, exist_ok=True)
        except OSError as e:
            log.warning("无法创建元数据目录 %s: %s", META_DIR, e)
            return
        old_meta = os.path.join(directory, ".meta")
        moved = 0
        try:
            names = os.listdir(old_meta)
        except OSError:
            names = []
        for fn in names:
            if not fn.endswith(".json"):
                continue
            src = os.path.join(old_meta, fn)
            dst = os.path.join(META_DIR, fn)
            try:
                if os.path.exists(dst):
                    os.unlink(src)
                else:
                    # 缓存目录与应用 data 目录可能位于不同挂载设备，需支持跨设备移动
                    shutil.move(src, dst)
                    moved += 1
            except OSError as e:
                log.warning("迁移缓存元数据失败 %s: %s", src, e)
        try:
            os.rmdir(old_meta)
        except OSError:
            pass
        old_jobs = os.path.join(directory, ".manual_jobs.json")
        if os.path.isfile(old_jobs):
            try:
                if os.path.exists(JOBS_FILE):
                    os.unlink(old_jobs)
                else:
                    shutil.move(old_jobs, JOBS_FILE)
                    moved += 1
            except OSError as e:
                log.warning("迁移手动任务文件失败 %s: %s", old_jobs, e)
        if moved:
            log.info("已迁移 %d 个 JSON 元数据到 %s", moved, DATA_DIR)

    def _load_existing(self, directory: str):
        loaded = 0
        # 旧版本在缓存根目录留下的 <key>.bin / <key>.json 已被实际路径命名取代，直接清理
        try:
            for fn in os.listdir(directory):
                if re.fullmatch(r"[0-9a-f]{16}\.(bin|json|tmp)", fn):
                    try:
                        os.unlink(os.path.join(directory, fn))
                    except OSError:
                        pass
        except OSError:
            pass
        meta_dir = META_DIR
        try:
            names = os.listdir(meta_dir)
        except OSError:
            names = []
        for fn in names:
            if not fn.endswith(".json"):
                continue
            mp = os.path.join(meta_dir, fn)
            try:
                with open(mp, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                target = meta.get("target") or ""
                path = meta.get("path") or ""
                key = meta.get("key", "")
                rel_path = safe_rel_path(meta.get("rel_path") or "")
                if not target or not path or not rel_path or key != cache_key(target, path):
                    log.info("忽略无效缓存元数据 %s", fn)
                    for fp0 in (mp, os.path.join(meta_dir, str(key) + ".idx")):
                        try:
                            os.unlink(fp0)
                        except OSError:
                            pass
                    continue
                kind = meta.get("kind") or "prefetch"
                dp = os.path.join(directory, rel_path)
                if kind == "playing":
                    # 旧版本或异常退出时正在播放的缓存：保留为长期缓存，不再自动删除
                    kind = "prefetch"
                total = int(meta.get("total") or 0)
                chunk_size = int(meta.get("chunk_size") or 0)
                try:
                    disk_size = os.path.getsize(dp) if os.path.exists(dp) else -1
                except OSError:
                    disk_size = -1
                # 缓存文件只按实际已缓存的数据增长（不再预分配完整大小），旧的预分配文件也兼容
                if disk_size < 0:
                    # 缓存视频文件已被用户手动删除：移除旧元数据，下次用到时按新任务重新拉取
                    log.info("缓存文件缺失，移除旧元数据并作为新任务: %s", rel_path)
                    for fp0 in (mp, os.path.join(meta_dir, str(key) + ".idx")):
                        try:
                            os.unlink(fp0)
                        except OSError:
                            pass
                    continue
                if total <= 0 or chunk_size <= 0 or disk_size > total:
                    for p0 in (mp, dp, os.path.join(meta_dir, str(key) + ".idx")):
                        try:
                            os.unlink(p0)
                        except OSError:
                            pass
                    continue
                ent = CacheEntry(key, target, path, rel_path, total, chunk_size,
                                 meta.get("headers") or {}, directory, kind="prefetch")
                ent.created = meta.get("created", ent.created)
                ent.goal_bytes = max(0, int(meta.get("goal_bytes") or 0))
                ent.manual = bool(meta.get("manual"))
                ent.trigger_reason = str(meta.get("trigger_reason") or "")
                ent.failed_reason = str(meta.get("failed_reason") or "")
                ent.index_plan = meta.get("index_plan") if isinstance(meta.get("index_plan"), dict) else None
                side: set[int] = set()
                for c in (meta.get("sidecar_chunks") or []):
                    try:
                        ci = int(c)
                    except (TypeError, ValueError):
                        continue
                    if 0 < ci < ent.n_chunks:
                        side.add(ci)
                ent.sidecar_chunks = side
                written = [
                    [max(0, int(x[0])), min(total, int(x[1]))] for x in (meta.get("written") or [])
                    if isinstance(x, (list, tuple)) and len(x) == 2
                    and 0 <= int(x[0]) < int(x[1]) <= total
                ]
                try:
                    side_size = os.path.getsize(ent.sidecar_path)
                except OSError:
                    side_size = -1
                if meta.get("complete"):
                    ent.written = [[0, total]]
                    ent.status = "complete"
                    if side:
                        ent.materialize_sidecar()
                    try:
                        disk_size = os.path.getsize(dp)
                    except OSError:
                        disk_size = 0
                    try:
                        if disk_size > total:
                            os.truncate(dp, total)
                    except OSError:
                        pass
                    ent.rebuild_ready()
                else:
                    ent.status = "ready" if meta.get("status") == "ready" else "failed"
                    # 按每个分块的实际存放位置（主文件或 sidecar）裁剪已写入区间
                    if side:
                        segs: list[list[int]] = []
                        for s0, e0 in written:
                            lo = int(s0)
                            while lo < int(e0):
                                ci = lo // chunk_size
                                ce = min(int(e0), (ci + 1) * chunk_size)
                                lim = side_size if ci in side else disk_size
                                if lim > lo:
                                    segs.append([lo, min(ce, lim)])
                                lo = ce
                        written = _merge_intervals(segs)
                    else:
                        written = [[int(s0), min(int(e0), disk_size)] for s0, e0 in written
                                   if int(s0) < disk_size]
                    ent.written = written
                    ent.rebuild_ready()
                    # 旧缓存文件曾预分配为完整视频大小：收缩到主文件已缓存数据末尾
                    main_end = ent.main_end()
                    if disk_size > main_end:
                        try:
                            os.truncate(dp, main_end)
                            disk_size = main_end
                        except OSError:
                            pass
                    # 兼容旧缓存：把位于连续前缀之外的索引分块迁移到 sidecar，主文件保持紧凑
                    plan = ent.index_plan if isinstance(ent.index_plan, dict) and ent.index_plan.get("ranges") else None
                    if plan is not None:
                        idx_chs = index_chunks_for_plan(plan, total, chunk_size, ent.n_chunks)
                        sfd = self._prepare_sidecar(ent, idx_chs)
                        if sfd >= 0:
                            try:
                                os.close(sfd)
                            except OSError:
                                pass
                    if ent.bytes_done >= ent.total and ent.total > 0:
                        ent.status = "complete"
                        ent.materialize_sidecar()
                with self.lock:
                    self.cache[key] = ent
                loaded += 1
            except Exception as e:  # noqa
                log.warning("跳过无效缓存元数据 %s: %s", fn, e)
        log.info("缓存已加载: %d 条，目录 %s", loaded, directory)

    def reconfigure(self, old: dict, new: dict):
        if new["cache"]["strm_root"] != old["cache"]["strm_root"]:
            idx = StrmIndex(new["cache"]["strm_root"])
            idx.refresh()
            self.index = idx
        if new["cache"]["dir"] != old["cache"]["dir"]:
            threading.Thread(target=self._switch_dir, args=(new["cache"]["dir"],), name="switch-dir", daemon=True).start()
        stop_reason = None
        if old["cache"]["enabled"] and not new["cache"]["enabled"]:
            stop_reason = "缓存已关闭"
        elif old["cache"]["prefetch_next"] and not new["cache"]["prefetch_next"]:
            stop_reason = "预取下一集已关闭"
        if stop_reason:
            self._stop_active_prefetch(stop_reason)
            if not new["cache"]["enabled"]:
                self._cancel_all_manual_jobs("缓存已关闭")
        parallel_changed = old["cache"].get("parallel_caches") != new["cache"].get("parallel_caches")
        if new["cache"]["enabled"] and (
            parallel_changed or (not old["cache"]["enabled"] and new["cache"]["enabled"])
        ):
            self._schedule_manual_tasks()

    def _cancel_all_manual_jobs(self, message: str = ""):
        with self.jobs_lock:
            changed = False
            for task in self.manual_tasks:
                st = task.get("status")
                if st == "queued":
                    task["status"] = "cancelled"
                    task["error"] = message or "已取消"
                    task["updated"] = time.time()
                    changed = True
                elif st == "running":
                    ev = task.get("_stop")
                    if ev is not None:
                        ev.set()
                    changed = True
            if changed:
                self._save_jobs_locked()
        if changed:
            log.info("停止手动预缓存任务（%s）", message or "配置变更")

    def _stop_active_prefetch(self, reason: str = ""):
        with self.lock:
            ents = [e for e in self.cache.values() if e.kind == "prefetch" and e.status == "prefetching"]
            for e in ents:
                e.stop.set()
        if ents:
            log.info("停止 %d 个进行中的预取（%s）", len(ents), reason or "配置变更")

    def _switch_dir(self, new_dir: str):
        new_dir = os.path.normpath(new_dir)
        with self.dir_lock:
            with self.lock:
                ents = [e for e in self.cache.values() if e.status == "prefetching" or e.kind == "playing"]
                for e in ents:
                    e.stop.set()
                self.cache.clear()
                self.backoff.clear()
                self.triggered.clear()
            # 切换缓存目录时停止旧目录的手动任务
            with self.jobs_lock:
                for task in self.manual_tasks:
                    ev = task.get("_stop")
                    if ev is not None:
                        ev.set()
                self.manual_tasks = []
                self._save_jobs_locked()
            try:
                os.makedirs(new_dir, exist_ok=True)
            except OSError as e:
                log.error("无法创建新的缓存目录 %s: %s", new_dir, e)
                return
            self.dir = new_dir
            log.info("缓存目录已切换为 %s", new_dir)
            self._load_existing(new_dir)
            self._load_manual_jobs()

    # ---- duration probing & playback tracking
    def ensure_duration(self, target: str, path: str, total: int, key: str | None = None):
        if total <= 0:
            return
        key = key or cache_key(target, path)
        with self.lock:
            if key in self.durations or key in self.duration_pending or key in self.duration_failed:
                return
            self.duration_pending.add(key)
        threading.Thread(
            target=self._probe_duration_worker, args=(key, target, path, total),
            name=f"dur-{key[:6]}", daemon=True,
        ).start()

    def _probe_duration_worker(self, key: str, target: str, path: str, total: int):
        dur = 0.0
        try:
            dur = probe_duration(target, path, total)
        except Exception as e:  # noqa
            log.debug("时长探测失败 key=%s: %s", key[:8], e)
        now = time.time()
        with self.lock:
            self.duration_pending.discard(key)
            if dur > 0:
                self.durations[key] = dur
                st = self.play.get(key)
                if st:
                    for s in st.get("streams", {}).values():
                        s["prev_ts"] = now
                log.info("时长探测: %s 共 %.0f 秒", os.path.basename(unquote(path))[-50:], dur)
            else:
                self.duration_failed.add(key)

    def _clock_position(self, key: str, st: dict, now: float) -> float:
        """估算当前播放位置（字节）。

        优先使用客户端上报的真实播放进度（Emby/Jellyfin 系播放器的 PositionTicks）；
        没有上报时按 1x 平均码率时钟推进，并且不随播放器的缓冲/预读而提前跳变。
        """
        total = float(st.get("total", 0) or 0)
        if total <= 0:
            return 0.0
        dur = self.durations.get(key, 0.0)
        bitrate = (total / dur) if dur > 0 else 0.0
        read_end = float(st.get("read_end", 0.0) or 0.0)
        pos = None
        rep = self.reports.get(key)
        if rep is not None and bitrate > 0:
            age = now - float(rep.get("ts", 0.0) or 0.0)
            sec = rep.get("sec")
            if age <= EMBY_REPORT_TTL and sec is not None:
                # 客户端上报的真实播放位置：不再用已读取偏移截断（本地已有缓冲时位置会超前于读取进度）
                pos = float(sec) * bitrate
                if not rep.get("paused") and not rep.get("stopped"):
                    pos += bitrate * max(0.0, age)
                return max(0.0, min(pos, total))
        if pos is None:
            base = float(st.get("clock_pos", 0.0) or 0.0)
            if bitrate <= 0:
                # 时长未知（探测中或探测失败）时退化为按已读取到的偏移估算，保证预取触发可用
                fb = float(st.get("fallback_pos", base) or base)
                return max(0.0, min(fb, total))
            ts = float(st.get("clock_ts", now) or now)
            pos = base + bitrate * max(0.0, now - ts)
        if read_end > 0:
            pos = min(pos, read_end)
        return max(0.0, min(pos, total))

    def _check_trigger_locked(self, key: str, st: dict):
        """（需持有 self.lock）从 StrmCache 拉取的字节进度达到触发进度时，返回待触发的下一集预取参数。

        无论是播放器的正常播放请求还是缓冲/缓存下载，只要经过本网关读取到触发进度，
        就作为预加载下一集的信号。
        """
        c = self.hub.cfg["cache"]
        if not c["enabled"]:
            return None
        if st.get("triggered") or key in self.triggered:
            return None
        total = float(st.get("total", 0) or 0)
        if total <= 0:
            return None
        pulled = total if st.get("pull_done") else float(st.get("read_end", 0.0) or 0.0)
        ratio = min(pulled, total) / total
        if ratio < c["trigger_percent"] / 100.0:
            return None
        st["triggered"] = True
        self.triggered.add(key)
        return key, st.get("target", ""), st.get("path", ""), ratio, st.get("client", "")

    def _stream_begin(self, key: str, target: str, path: str, total: int,
                      start: int, length: int, client: str, player: str = "") -> int:
        """Register a real playback stream; small metadata probes return 0 and are ignored."""
        if total <= 0 or length <= 0:
            return 0
        if length <= 512 * 1024 and length < total * 0.02:
            return 0
        if start > 0 and start >= total * 0.9:
            tail_limit = min(16 * 1024 * 1024, max(1024 * 1024, total * 0.02))
            if length <= tail_limit:
                return 0
        now = time.time()
        req_start = float(start)
        req_end = float(start + length)
        with self.lock:
            st = self.play.get(key)
            is_new = st is None
            if is_new:
                st = {
                    "target": target, "path": path, "total": total,
                    "first_ts": now, "last_ts": now, "client": client,
                    "player": player or "",
                    "triggered": False, "ratio": 0.0,
                    "position": req_start, "clock_pos": req_start, "clock_ts": now,
                    "read_end": req_start, "last_req_start": req_start,
                    "fallback_pos": req_start,
                    "active_sid": None, "last_active_ts": now,
                    "ended_ts": 0.0, "pull_done": False, "streams": {},
                }
                self.play[key] = st
            st["total"] = total
            st["client"] = client
            if player:
                st["player"] = player
            st["last_ts"] = now
            st["ended_ts"] = 0.0
            self.stream_seq += 1
            sid = self.stream_seq
            st["streams"][sid] = {
                "start": int(start), "length": int(length), "sent": 0,
                "prev_ts": now, "active": True,
            }
            if len(st["streams"]) > 24:
                for old_sid in sorted(st["streams"])[: len(st["streams"]) - 24]:
                    if old_sid != st.get("active_sid") and not st["streams"][old_sid].get("active"):
                        st["streams"].pop(old_sid, None)
            if is_new:
                # 新的一集开始播放：结束此前既无活跃流也无实时进度上报的旧播放状态
                for ok, ost in list(self.play.items()):
                    if ok == key or any(s.get("active") for s in ost.get("streams", {}).values()):
                        continue
                    ore = self.reports.get(ok)
                    if ore and now - float(ore.get("ts", 0.0) or 0.0) <= EMBY_REPORT_TTL and not ore.get("stopped"):
                        continue
                    if not ost.get("ended_ts"):
                        ost["ended_ts"] = now
                # 新会话从首次请求位置起播
                st["clock_pos"] = req_start
                st["clock_ts"] = now
                st["read_end"] = req_start
                st["last_req_start"] = req_start
                old_rep = self.reports.get(key)
                if old_rep is not None and (
                    old_rep.get("stopped") or now - float(old_rep.get("ts", 0.0) or 0.0) > EMBY_REPORT_TTL
                ):
                    self.reports.pop(key, None)
            else:
                read_end = float(st.get("read_end", req_start) or req_start)
                last_start = float(st.get("last_req_start", req_start) or req_start)
                gap = now - float(st.get("last_active_ts", now) or now)
                # 长时间静默后恢复（暂停/缓冲）：时钟按上次活动时刻冻结，不把停顿算成播放进度
                if gap >= PLAY_PAUSE_GAP:
                    st["clock_pos"] = self._clock_position(key, st, float(st.get("last_active_ts", now) or now))
                    st["clock_ts"] = now
                active_other = any(s.get("active") and osid != sid for osid, s in st["streams"].items())
                # 播放器的缓冲预读会连续发起大跨度请求（甚至并行多连接），这类前跳不改变播放位置；
                # 只有「停顿后重新发起」或回跳才视为用户 seek，并按新位置重置时钟。
                seek = req_start < last_start - PLAY_JUMP_TOL or (
                    req_start > read_end + PLAY_JUMP_TOL and not active_other and gap >= PLAY_SEEK_GAP
                )
                if seek:
                    st["clock_pos"] = req_start
                    st["clock_ts"] = now
                    if not st.get("pull_done"):
                        st["read_end"] = req_start
                    st["last_req_start"] = req_start
                    st["fallback_pos"] = req_start
                    self.reports.pop(key, None)
                elif req_start > last_start:
                    st["last_req_start"] = req_start
            st["position"] = self._clock_position(key, st, now)
            st["active_sid"] = sid
            st["last_active_ts"] = now
            st["ratio"] = round(st["position"] / total, 4)
        self.ensure_duration(target, path, total, key)
        return sid

    def _stream_update(self, key: str, sid: int, sent_total: int):
        """刷新活跃时间，并按播放时钟推进进度；到达触发进度时触发下一集预取。"""
        if not sid:
            return
        now = time.time()
        fire = None
        with self.lock:
            st = self.play.get(key)
            if st is None:
                return
            stream = st["streams"].get(sid)
            if stream is None:
                return
            delta = sent_total - stream["sent"]
            if delta <= 0:
                return
            stream["sent"] = sent_total
            st["last_ts"] = now
            st["last_active_ts"] = now
            total = float(st.get("total", 0) or 0)
            deliv = min(total, float(stream["start"]) + float(sent_total)) if total > 0 else 0.0
            # 任意并发流的已下发偏移都计入「从 StrmCache 拉取进度」
            if deliv > float(st.get("read_end", 0.0) or 0.0):
                st["read_end"] = deliv
            if total > 0 and deliv >= total * 0.999:
                st["read_end"] = total
                st["pull_done"] = True
            fire = self._check_trigger_locked(key, st)
            if st.get("active_sid") != sid:
                return
            if total <= 0:
                return
            if deliv > float(st.get("fallback_pos", 0.0) or 0.0):
                st["fallback_pos"] = deliv
            pos = self._clock_position(key, st, now)
            st["position"] = pos
            st["ratio"] = round(pos / total, 4)
        if fire:
            self._trigger_next(*fire)

    def _stream_end(self, key: str, sid: int):
        if not sid:
            return
        now = time.time()
        with self.lock:
            st = self.play.get(key)
            if not st:
                return
            s = st["streams"].get(sid)
            if s:
                s["active"] = False
            active = [osid for osid, x in st["streams"].items() if x.get("active")]
            if active:
                if st.get("active_sid") not in active:
                    st["active_sid"] = active[-1]
            else:
                st["ended_ts"] = now
                ent = self.cache.get(key)
                if ent is not None and ent.kind == "playing":
                    ent.last_stream_ts = now

    def _trigger_next(self, key: str, target: str, path: str, ratio: float, client: str):
        c = self.hub.cfg["cache"]
        if not c["prefetch_next"]:
            log.info("TRIGGER 进度=%.1f%% 预取下一集已关闭 path=%s", ratio * 100, os.path.basename(unquote(path))[-60:])
            return
        idx = self.index
        self._maybe_refresh_index()
        next_path, next_strm = idx.next_episode_url(path)
        if next_path:
            log.info("TRIGGER 进度=%.1f%% 客户端=%s 当前=%s 下一集=%s", ratio * 100, client,
                     os.path.basename(unquote(path))[-60:], os.path.basename(next_strm or ""))
            self.start_prefetch(target, next_path, f"ratio={ratio * 100:.0f}%", trigger_key=key)
        else:
            log.info("TRIGGER 进度=%.1f%% 客户端=%s 没有下一集（季/系列末尾）", ratio * 100, client)

    def _release_trigger(self, trigger_key: str | None):
        if not trigger_key:
            return
        with self.lock:
            self.triggered.discard(trigger_key)
            st = self.play.get(trigger_key)
            if st is not None:
                st["triggered"] = False

    # ---- cache file naming & playing cache
    def cache_rel_path(self, path: str, headers: dict | None = None, key: str = "") -> str:
        """把播放地址映射为 STRM 目录下的真实相对路径与真实视频文件名（扩展名取 URL/Content-Type）。"""
        ext = video_extension(path, headers)
        if media_proxy.stream_item(path):
            fn = content_disposition_filename((headers or {}).get("Content-Disposition"))
            if fn:
                fn_ext = os.path.splitext(fn)[1].lower()
                use_ext = fn_ext if re.fullmatch(r"\.[a-z0-9]{2,5}", fn_ext) else ext
                rel = self.index.rel_for_filename(fn)
                if rel:
                    base = rel[:-5] if rel.lower().endswith(".strm") else rel
                    out = safe_rel_path("_Emby/" + base + use_ext)
                    if out:
                        return out
                name = safe_rel_path(fn).split("/")[-1]
                prefix = (key[:8] + "_") if key else ""
                return f"_Emby/{prefix}{name}"
        rel = self.index.rel_for(path)
        if rel:
            base = rel[:-5] if rel.lower().endswith(".strm") else rel
            out = safe_rel_path(base + ext)
            if out:
                return out
        base_name = os.path.basename(unquote(urlsplit(path).path)) or "video"
        stem, cur_ext = os.path.splitext(base_name)
        name = safe_rel_path((stem or "video") + (ext or cur_ext or ".mp4")).split("/")[-1]
        prefix = (key[:8] + "_") if key else ""
        return f"_未索引/{prefix}{name}"

    def _ensure_playing(self, key: str, target: str, path: str, total: int,
                        headers: dict | None, start: int = 0) -> "CacheEntry | None":
        """播放真实开始时：把预取条目转为播放缓存，或新建播放缓存文件（边播边写）。"""
        if total <= 0 or not self.hub.cfg["cache"]["enabled"]:
            return None
        # 开始播放在手动预缓存列表中的文件：保留手动任务并标记为「播放中暂停」，
        # 由播放缓存接手；播放结束后再检查是否完成、未完成则继续手动缓存
        self._pause_manual_for_key(key, "playing")
        created = converted = False
        now = time.time()
        with self.lock:
            ent = self.cache.get(key)
            if ent is not None:
                if ent.kind == "prefetch":
                    ent.kind = "playing"
                    ent.status = "playing"
                    ent.stop.set()
                    ent.play_pull_started = False  # 旧后台拉取已取消，重播时允许重新启动
                    ent.manual = False
                    ent.goal_bytes = 0
                    ent.trigger_reason = "正在播放"
                    self.backoff.pop(key, None)
                    converted = True
                ent.last_access = now
                ent.last_stream_ts = now
            else:
                rel = self.cache_rel_path(path, headers, key)
                chunk_size = max(1024, CHUNK_SIZE_MB * 1048576)
                ent = CacheEntry(key, target, path, rel, total, chunk_size, headers or {}, self.dir, kind="playing")
                ent.trigger_reason = "正在播放"
                ent.last_access = now
                ent.last_stream_ts = now
                self.cache[key] = ent
                created = True
        if not (created or converted):
            # 播放暂停取消后恢复播放：重启后台整集拉取（从已缓存字节续传）
            if (ent.kind == "playing" and ent.status != "complete" and ent.stop.is_set()
                    and ent.total > 0 and ent.bytes_done < ent.total * 0.999
                    and not getattr(ent, "play_pull_started", False)):
                ent.stop.clear()
                ent.play_pull_started = False
                start_pull = True
            else:
                return ent
        try:
            os.makedirs(os.path.dirname(ent.data_path), exist_ok=True)
            # 不预分配完整视频大小：文件只随实际写入的缓存数据增长
            fd = os.open(ent.data_path, os.O_RDWR | os.O_CREAT, 0o644)
            os.close(fd)
        except OSError as e:
            log.warning("无法创建播放缓存文件 %s: %s", ent.data_path, e)
            with self.lock:
                if self.cache.get(key) is ent:
                    self.cache.pop(key, None)
            return None
        ent.save_meta(False)
        if converted:
            log.info("PLAY 开始播放，取消预缓存并转为播放缓存: %s", ent.rel_path)
        else:
            log.info("PLAY 开始播放，创建播放缓存: %s", ent.rel_path)
        # 播放开始后按该请求后台拉取整集，直到 100%；与「已缓存文件」进度保持一致
        start_pull = False
        with self.lock:
            if ent.total > 0 and ent.bytes_done < ent.total * 0.999 and not getattr(ent, "play_pull_started", False):
                ent.play_pull_started = True
                start_pull = True
        if start_pull:
            threading.Thread(
                target=self._play_pull_thread, args=(ent, headers or {}),
                name=f"playpull-{key[:8]}", daemon=True,
            ).start()
        return ent

    def _play_pull_thread(self, ent: "CacheEntry", headers: dict):
        try:
            # 起播后先让播放器把首个请求（通常先取索引分块）取完，再开始整集拉取：
            # 避免后台并发抢占上游带宽，导致起播缓冲变慢
            for _ in range(PLAY_PULL_DELAY_TENTHS):
                time.sleep(0.1)
                if not getattr(ent, "play_pull_started", False):
                    return  # 播放已结束或被接管，不再拉取
            self._prefetch_runner(
                ent.target, ent.path, "正在播放", None,
                for_play=True, probe=(ent.total, headers or ent.headers),
            )
        except Exception as e:  # noqa
            log.warning("PLAY 整集拉取失败 rel=%s err=%s", ent.rel_path, e)

    def _prefetch_goal_bytes(self, key: str, total: int, ent: "CacheEntry | None" = None) -> int:
        """预取目标字节数：播放整集拉取取完整文件；手动任务用自身目标；自动预取按分钟数阈值。"""
        if ent is not None:
            if ent.kind == "playing":
                return int(total)
            if ent.goal_bytes > 0:
                return min(int(total), int(ent.goal_bytes))
        c = self.hub.cfg["cache"]
        goals = [int(total)]
        mins = int(c.get("prefetch_minutes") or 0)
        with self.lock:
            dur = float(self.durations.get(key, 0.0) or 0.0)
        if mins > 0 and dur > 0:
            goals.append(max(1, int(total * min(1.0, mins * 60.0 / dur))))
        return min(goals)

    def _prefetch_reached(self, ent: "CacheEntry", total: int) -> bool:
        if total <= 0:
            return True
        return ent.bytes_done >= self._prefetch_goal_bytes(ent.key, total, ent)

    def _mark_prefetch_ready(self, ent: "CacheEntry", total: int):
        with self.lock:
            if ent.kind == "prefetch" and ent.status == "prefetching":
                ent.status = "complete" if ent.bytes_done >= total else "ready"
        ent.stop.set()

    def start_prefetch(self, target: str, path: str, reason: str, trigger_key: str | None = None):
        c = self.hub.cfg["cache"]
        if not c["enabled"] or not c["prefetch_next"]:
            self._release_trigger(trigger_key)
            return
        key = cache_key(target, path)
        # 自动预取（如预加载下一集）与手动预缓存冲突时：移出手动预缓存，由自动预取接管
        takeover = self._takeover_manual_for_auto(key, target, path, reason)
        if takeover == "continue":
            return
        now = time.time()
        with self.lock:
            ent = self.cache.get(key)
            if ent is not None:
                if ent.kind == "playing" or ent.status in ("prefetching", "complete"):
                    return
                # 已缓存一部分的手动/自动条目：继续按自动预取目标补全
                if ent.manual:
                    ent.manual = False
                    ent.goal_bytes = 0
                    ent.trigger_reason = reason
            if self.backoff.get(key, 0) > now:
                return
            self.backoff[key] = now + RETRY_COOLDOWN_SEC
        threading.Thread(
            target=self._prefetch_thread, args=(target, path, reason, trigger_key),
            name=f"prefetch-{path[-16:]}", daemon=True,
        ).start()

    def _prefetch_thread(self, target: str, path: str, reason: str, trigger_key: str | None):
        try:
            self._prefetch_runner(target, path, reason, trigger_key)
        except Exception as e:  # noqa
            log.warning("PREFETCH 失败 path=%s err=%s", path[-60:], e)
            with self.lock:
                self.backoff[cache_key(target, path)] = time.time() + RETRY_COOLDOWN_SEC
            self._release_trigger(trigger_key)

    def _prepare_sidecar(self, ent: "CacheEntry", index_chunks: list[int]) -> int:
        """把位于连续缓存前缀之外的索引分块改存到应用数据目录的 sidecar。

        主缓存文件因此保持紧凑（逻辑大小≈已缓存大小，不再因尾部索引被撑到整集大小）；
        读取索引时透明地从 sidecar 提供，缓存完整后由 materialize_sidecar 合并回主文件。
        返回打开的 sidecar fd（无需 sidecar 时返回 -1）。
        """
        cs = ent.chunk_size
        if cs <= 0 or ent.total <= 0:
            return -1
        with ent.write_lock:
            wr = [[int(s), int(e)] for s, e in ent.written]
            existing = {c for c in ent.sidecar_chunks if 0 < c < ent.n_chunks}
        # 连续缓存前缀末端：只有落在该前缀之外的索引分块才需要暂存到 sidecar
        pe = 0
        for s0, e0 in wr:
            if s0 <= pe:
                pe = max(pe, e0)
            else:
                break
        targets = {c for c in index_chunks if c > 0 and c * cs >= pe}
        need = targets | existing
        if not need:
            return -1
        try:
            os.makedirs(ent.meta_dir, exist_ok=True)
            sfd = os.open(ent.sidecar_path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as e:
            log.warning("无法创建索引暂存文件 %s: %s", ent.sidecar_path, e)
            return -1
        mfd = -1
        added = need - existing
        try:
            need_copy = [c for c in sorted(need) if c not in existing]
            # 先登记归属再搬运：并发写入（播放透传）从此分块新到的字节会直接写入 sidecar，
            # 主文件只负责搬走此前已有的字节，避免两边竞态丢数据
            if added:
                with ent.write_lock:
                    ent.sidecar_chunks.update(added)
            if need_copy:
                mfd = os.open(ent.data_path, os.O_RDWR)
                for cid in need_copy:
                    cstart = cid * cs
                    cend = min(ent.total, cstart + cs)
                    for s0, e0 in wr:
                        a = max(s0, cstart)
                        b = min(e0, cend)
                        if a >= b:
                            continue
                        # 主文件里已写入的该分块数据（含旧版缓存或播放透传的部分）搬到 sidecar
                        off = a
                        while off < b:
                            want = min(1024 * 1024, b - off)
                            buf = os.pread(mfd, want, off)
                            if not buf:
                                break
                            done = 0
                            while done < len(buf):
                                done += os.pwrite(sfd, buf[done:], off + done)
                            off += len(buf)
            ent.save_meta(False)
            # 收缩主缓存文件：去掉远端索引分块留下的稀疏空洞尺寸，只保留主文件实际缓存的前缀
            main_end = ent.main_end()
            try:
                if os.path.getsize(ent.data_path) > main_end:
                    os.truncate(ent.data_path, main_end)
            except OSError:
                pass
        except OSError as e:
            # 搬运失败：撤销本次新登记的 sidecar 归属（主文件尚未截断，数据仍完整）
            if added:
                with ent.write_lock:
                    ent.sidecar_chunks.difference_update(added)
            log.warning("索引分块迁移到暂存文件失败 %s: %s", ent.rel_path, e)
            try:
                os.close(sfd)
            except OSError:
                pass
            sfd = -1
        finally:
            if mfd >= 0:
                try:
                    os.close(mfd)
                except OSError:
                    pass
        return sfd

    def _prefetch_runner(self, target: str, path: str, reason: str, trigger_key: str | None,
                         goal_bytes: int = 0, manual: bool = False,
                         probe: tuple[int, dict] | None = None,
                         stop_event: threading.Event | None = None,
                         for_play: bool = False,
                         index_only: bool = False,
                         index_plan: dict | None = None) -> str:
        """缓存一个视频文件：自动预取下一集、播放整集拉取与手动预缓存共用。
        for_play=True 时保留 kind=playing，按完整文件大小后台拉满；
        index_only=True 时只下载容器索引分块（moov / Cues 等），不下载帧数据。
        返回 "done"（达到目标或已完整）/"stopped"/"failed"/"playing"/"skipped:<原因>"。"""
        key = cache_key(target, path)
        tag = "PLAYPULL" if for_play else "PREFETCH"
        workers = PREFETCH_WORKERS
        chunk_size = max(1024, CHUNK_SIZE_MB * 1048576)
        t0 = time.time()
        if probe is not None:
            total, hdrs = probe
        else:
            total, hdrs = probe_upstream(target, path)
        if total <= 0:
            log.warning("PREFETCH 跳过 path=%s total=%s", path[-60:], total)
            self._release_trigger(trigger_key)
            return "failed"
        self.ensure_duration(target, path, total, key)

        def job_stopped() -> bool:
            return bool(stop_event is not None and stop_event.is_set())

        if job_stopped():
            self._release_trigger(trigger_key)
            return "stopped"

        if not manual and not for_play:
            mins_cfg = int(self.hub.cfg["cache"].get("prefetch_minutes") or 0)
            if mins_cfg > 0:
                # 自动预取需要按视频时长换算目标字节数：等待时长探测完成（最多约 3 秒），避免误按完整文件下载
                self.ensure_duration(target, path, total, key)
                wait_until = time.time() + 3.0
                while time.time() < wait_until:
                    with self.lock:
                        if key in self.durations or key in self.duration_failed or key not in self.duration_pending:
                            break
                    time.sleep(0.03)

        ent: CacheEntry | None = None
        resume = False
        stale = None
        with self.dir_lock:
            directory = self.dir
        with self.lock:
            existing = self.cache.get(key)
            if existing is not None:
                if not for_play:
                    if existing.kind == "playing":
                        return "skipped:正在播放，已跳过"
                    if existing.status == "prefetching":
                        return "skipped:已有预取任务在进行"
                if (
                    existing.total != total
                    or existing.chunk_size != chunk_size
                    or not os.path.exists(existing.data_path)
                ):
                    if existing.readers > 0:
                        return "skipped:缓存文件正在被读取"
                    self.cache.pop(key, None)
                    stale = existing
                    existing = None
            if existing is not None:
                ent = existing
                if index_only:
                    ent.goal_bytes = 0  # 索引分块目标在下方定位完成后设置
                    ent.manual = manual
                elif manual:
                    ent.goal_bytes = max(0, int(goal_bytes or 0))
                    ent.manual = True
                else:
                    ent.goal_bytes = 0
                    ent.manual = False
                ent.failed_reason = ""
                if reason:
                    ent.trigger_reason = reason
                cur_goal = total if for_play else (
                    ent.goal_bytes if (manual and ent.goal_bytes > 0)
                    else self._prefetch_goal_bytes(key, total, ent)
                )
                if ent.status == "complete" or (not index_only and ent.bytes_done >= cur_goal):
                    ent.status = "complete" if ent.bytes_done >= total else "ready"
                    ent.last_meta_save = time.time()
                    ent.save_meta(ent.status == "complete")
                    return "done"
                ent.status = "playing" if for_play else "prefetching"
                ent.stop.clear()
                ent.failed_chunks = 0
                ent.headers = {k: v for k, v in hdrs.items() if k in KEEP_UPSTREAM_HEADERS and v} or ent.headers
                self.backoff.pop(key, None)
                resume = True
            else:
                if job_stopped():
                    self._release_trigger(trigger_key)
                    return "stopped"
                rel = self.cache_rel_path(path, hdrs, key)
                ent = CacheEntry(key, target, path, rel, total, chunk_size, hdrs, directory,
                                 kind="playing" if for_play else "prefetch")
                ent.goal_bytes = 0 if index_only else (max(0, int(goal_bytes or 0)) if manual else 0)
                ent.manual = manual
                ent.trigger_reason = reason
                self.cache[key] = ent
        if stale is not None:
            self._remove_entry_files(stale)
        ent.last_access = time.time()

        # 索引定位（index_only 时据此确定只下载哪些分块与目标准确字节数）
        plan = ent.index_plan if isinstance(ent.index_plan, dict) and ent.index_plan.get("ranges") else None
        if plan is None:
            plan = index_plan if isinstance(index_plan, dict) and index_plan.get("ranges") else None
        if plan is None:
            plan = locate_index_plan(target, path, total, hdrs, chunk_size)
        if ent.index_plan != plan:
            ent.index_plan = plan
        index_chunks = index_chunks_for_plan(plan, total, chunk_size, ent.n_chunks)
        if index_only:
            ent.goal_bytes = sum(min(total, (i + 1) * chunk_size) - i * chunk_size for i in index_chunks)

        sfd = -1
        try:
            os.makedirs(os.path.dirname(ent.data_path), exist_ok=True)
            if resume:
                # 继续写入已有缓存文件：只追加缺失分块，不预分配完整大小、不清空已缓存数据
                fd = os.open(ent.data_path, os.O_RDWR)
            else:
                fd = os.open(ent.data_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
            # 必须在缓存文件创建后写元数据，否则 save_meta 会认为文件被删除并清空元数据
            ent.save_meta(False)
        except OSError as e:
            log.warning("PREFETCH 无法创建缓存文件 %s: %s", ent.data_path, e)
            with self.lock:
                if self.cache.get(key) is ent:
                    self.cache.pop(key, None)
            self._release_trigger(trigger_key)
            return "failed"

        log.info("%s 开始 reason=%s total=%.2fGB goal=%.2fGB chunks=%d workers=%d resume=%s manual=%s rel=%s",
                 tag, reason, total / 1073741824, self._prefetch_goal_bytes(key, total, ent) / 1073741824,
                 ent.n_chunks, workers, resume, manual, ent.rel_path)
        with self.lock:
            if self.cache.get(key) is not ent or (not for_play and ent.kind != "prefetch"):
                for fd0 in (fd, sfd):
                    if fd0 >= 0:
                        try:
                            os.close(fd0)
                        except OSError:
                            pass
                return "skipped:条目状态已变化"

        q: "queue.Queue[int]" = queue.Queue()
        goal_now = self._prefetch_goal_bytes(key, total, ent)
        # 目标已知时只排队目标范围内需要的分块，避免多下目标之外的数据占用空间
        need_chunks = ent.n_chunks if goal_now >= total else min(
            ent.n_chunks, (goal_now + chunk_size - 1) // chunk_size
        )
        # 索引/头信息定位：拿 STRM 路径的扩展名 / Content-Type（必要时嗅探文件头）判断容器类型，
        # 解析出索引在头部还是尾部及精确字节区间。第一阶段只缓存索引信息分块，
        # 等它们全部就绪后才开始缓存音视频帧数据（预取、播放拉取、手动预缓存共用）。
        sfd = self._prepare_sidecar(ent, index_chunks)
        index_set = set(index_chunks)
        queued: set[int] = set()
        failed_idx: list[int] = []
        data_chunks = [] if index_only else [i for i in range(need_chunks) if i not in index_set]
        log.info("%s 索引定位 kind=%s %s 字节范围=%s 分块=%s index_only=%s rel=%s", tag, plan.get("kind"),
                 plan.get("label"), plan.get("ranges"), index_chunks[:24], index_only, ent.rel_path)

        def index_ready() -> bool:
            return all(ent.ready[i] for i in index_chunks)

        def goal_reached() -> bool:
            return index_ready() and (index_only or self._prefetch_reached(ent, total))

        def enqueue(idx: int):
            if idx < 0 or idx >= ent.n_chunks or idx in queued or ent.ready[idx]:
                return
            queued.add(idx)
            q.put(idx)

        index_pending = {i for i in index_chunks if not ent.ready[i]}
        index_failed: set[int] = set()
        idx_lock = threading.Lock()
        index_ev = threading.Event()
        abort_ev = threading.Event()
        # phase=index：只处理索引分块，队列空了 worker 等待；phase=data：帧数据分块已全部入队
        phase = ["index" if index_pending else "data"]
        for idx in index_chunks:
            enqueue(idx)
        if phase[0] == "data":
            # 索引分块已全部就绪（续传或小文件）：直接排队视频帧数据分块
            for i in data_chunks:
                enqueue(i)
        pending = q.qsize()
        if pending == 0:
            for fd0 in (fd, sfd):
                if fd0 >= 0:
                    try:
                        os.close(fd0)
                    except OSError:
                        pass
            if not index_only:
                ent.mark_written(0, total)
            if for_play:
                ent.status = "playing"
            elif index_only:
                ent.status = "complete" if ent.bytes_done >= total else "ready"
                ent.failed_reason = ""
                ent.last_meta_save = time.time()
                ent.save_meta(ent.status == "complete")
            else:
                ent.status = "complete"
                ent.failed_reason = ""
                ent.last_meta_save = time.time()
                ent.save_meta(True)
            return "done"
        progress_mark = [int(ent.bytes_done * 100 / total)]

        def mark_ready():
            if for_play:
                with self.lock:
                    if ent.status != "complete":
                        ent.status = "complete" if ent.bytes_done >= total else "playing"
                        ent.last_meta_save = time.time()
                        ent.save_meta(ent.status == "complete")
                ent.stop.set()
            else:
                self._mark_prefetch_ready(ent, total)

        def worker(wid: int):
            while (not ent.stop.is_set() and not job_stopped() and not abort_ev.is_set()
                   and (for_play or ent.kind == "prefetch")):
                if goal_reached():
                    mark_ready()
                    return
                try:
                    idx = q.get(timeout=0.2)
                except queue.Empty:
                    # 索引阶段队列空：等主线程放行视频帧数据分块；数据阶段队列空：任务结束
                    if phase[0] == "data":
                        return
                    continue
                if ent.ready[idx]:
                    continue
                start = idx * chunk_size
                end = min(total - 1, start + chunk_size - 1)
                want = end - start + 1
                ok = False
                aborted = False
                last_err = None
                # 登记为正在回源下载：播放请求命中同一分块时等待它完成，避免重复下载抢带宽
                chunk_ev = threading.Event()
                ent.inflight[idx] = chunk_ev
                try:
                    for attempt in range(3):
                        if (ent.stop.is_set() or job_stopped() or abort_ev.is_set()
                                or (not for_play and ent.kind != "prefetch")):
                            aborted = True
                            break
                        conn = None
                        try:
                            conn, resp = open_upstream(
                                target, "GET", path,
                                {"Range": f"bytes={start}-{end}", "User-Agent": UA_DEFAULT},
                                READ_TIMEOUT,
                            )
                            if resp is None:
                                raise RuntimeError("no response")
                            if resp.status not in (200, 206):
                                raise RuntimeError(f"HTTP {resp.status}")
                            if resp.status == 200 and start > 0:
                                raise RuntimeError("upstream ignored Range")
                            got = 0
                            off = start
                            while got < want:
                                if (ent.stop.is_set() or job_stopped() or abort_ev.is_set()
                                        or (not for_play and ent.kind != "prefetch")):
                                    aborted = True
                                    break
                                block = resp.read(min(STREAM_BLOCK, want - got))
                                if not block:
                                    break
                                target_fd = sfd if (sfd >= 0 and idx in ent.sidecar_chunks) else fd
                                n = os.pwrite(target_fd, block, off)
                                off += n
                                got += n
                            if aborted:
                                # 中断前已落盘的部分也要登记，保证已缓存进度与文件大小一致
                                if got > 0:
                                    ent.mark_written(start, got)
                                break
                            if got != want:
                                raise RuntimeError(f"short read {got}/{want}")
                            ok = True
                            break
                        except Exception as e:  # noqa
                            last_err = e
                            time.sleep(0.8 + attempt * 0.7)
                        finally:
                            if conn is not None:
                                try:
                                    conn.close()
                                except Exception:
                                    pass
                finally:
                    ent.inflight.pop(idx, None)
                    chunk_ev.set()
                if aborted:
                    if abort_ev.is_set():
                        return
                    if (for_play or ent.kind == "prefetch") and not ent.stop.is_set() and not job_stopped():
                        q.put(idx)
                        continue
                    return
                if ok:
                    ent.mark_written(start, want)
                    if idx in index_set:
                        with idx_lock:
                            index_pending.discard(idx)
                            if not index_pending:
                                index_ev.set()
                    now_m = time.time()
                    if now_m - ent.last_meta_save >= 5.0:
                        ent.last_meta_save = now_m
                        ent.save_meta(False)
                    if goal_reached():
                        mark_ready()
                        return
                    with self.lock:
                        done = ent.bytes_done
                    pct = int(done * 100 / total)
                    if pct >= progress_mark[0] + 10:
                        progress_mark[0] = pct
                        elapsed = max(0.1, time.time() - t0)
                        speed = done / elapsed / 1048576
                        log.info("%s %d%% (%.1f/%.1fGB) %.1fMB/s rel=%s",
                                 tag, pct, done / 1073741824, total / 1073741824, speed, ent.rel_path)
                else:
                    ent.failed_chunks += 1
                    failed_idx.append(idx)
                    log.warning("%s 分块 %d 失败 path=%s err=%s", tag, idx, path[-60:], last_err)
                    if idx in index_set:
                        with idx_lock:
                            index_pending.discard(idx)
                            index_failed.add(idx)
                            if not index_pending:
                                index_ev.set()

        threads = [threading.Thread(target=worker, args=(i,), name=f"pf-w{i}", daemon=True) for i in range(workers)]
        for t in threads:
            t.start()
        if phase[0] == "index":
            # 阶段一：等索引/头信息分块全部下载完成（成功或失败）后，才放行阶段二的视频帧数据
            while (not index_ev.is_set() and not ent.stop.is_set() and not job_stopped()
                   and (for_play or ent.kind == "prefetch")):
                index_ev.wait(0.1)
            if index_failed:
                abort_ev.set()
            elif (not ent.stop.is_set() and not job_stopped()
                  and (for_play or ent.kind == "prefetch") and not abort_ev.is_set()):
                for i in data_chunks:
                    enqueue(i)
            phase[0] = "data"
        for t in threads:
            t.join()
        for fd0 in (fd, sfd):
            if fd0 >= 0:
                try:
                    os.close(fd0)
                except OSError:
                    pass
        ent.last_access = time.time()
        if index_failed and not job_stopped() and not self.shutting_down:
            label = plan.get("label") or "索引/头信息"
            log.warning("%s 索引阶段失败（%s）chunks=%s rel=%s",
                        tag, label, sorted(index_failed)[:8], ent.rel_path)
            ent.failed_reason = f"{label} 缓存失败"
            if for_play:
                with self.lock:
                    if ent.status != "complete":
                        ent.status = "complete" if ent.bytes_done >= total * 0.999 else "playing"
                    ent.last_meta_save = time.time()
                    ent.save_meta(ent.status == "complete")
                self._release_trigger(trigger_key)
                return "failed"
            if ent.kind == "prefetch":
                ent.status = "failed"
                ent.last_meta_save = time.time()
                try:
                    ent.save_meta(False)
                except Exception:  # noqa
                    pass
                with self.lock:
                    self.backoff[key] = time.time() + RETRY_COOLDOWN_SEC
            self._release_trigger(trigger_key)
            return "failed"
        if for_play:
            with self.lock:
                if ent.status != "complete":
                    ent.status = "complete" if ent.bytes_done >= total * 0.999 else "playing"
                    ent.last_meta_save = time.time()
                    ent.save_meta(ent.status == "complete")
            self._release_trigger(trigger_key)
            return "done" if ent.bytes_done >= total * 0.999 else "stopped"
        if ent.kind == "prefetch":
            # 清理被中止/超出目标的未记录尾部数据，缓存文件只保留已缓存的数据大小
            goal_now = self._prefetch_goal_bytes(key, total, ent)
            with ent.write_lock:
                max_end = max((int(e) for _s, e in ent.written), default=0)
            keep = max_end
            if goal_now > 0 and max_end > goal_now and ent.bytes_done >= goal_now:
                # 已达成目标：把最后一个分块中超出目标的部分截断，避免多占磁盘
                keep = min(max_end, goal_now)
            if keep < total:
                # 按目标截断，但索引/头信息所在分块必须完整保留：
                # 起播时播放器先取这些位置，若按目标截掉，后续起播仍要回源取索引而卡顿
                with ent.write_lock:
                    segs: list[list[int]] = []
                    for s0, e0 in ent.written:
                        a0, b0 = int(s0), int(e0)
                        if a0 < keep:
                            segs.append([a0, min(b0, keep)])
                        lo = a0
                        while lo < b0:
                            ci = lo // chunk_size
                            cend = min(b0, (ci + 1) * chunk_size)
                            if ci in index_set:
                                segs.append([lo, cend])
                            lo = cend
                    ent.written = _merge_intervals(segs)
                ent.rebuild_ready()
                # 已截断为目标大小（非完整文件）时不能标记为 complete
                if ent.status == "complete" and ent.bytes_done < total:
                    ent.status = "ready"
                keep = max((int(e) for _s, e in ent.written), default=0)
            # 主缓存文件只保留实际落在主文件里的数据末尾（索引分块在 sidecar，不撑大主文件）
            main_keep = ent.main_end()
            try:
                if os.path.getsize(ent.data_path) > main_keep:
                    os.truncate(ent.data_path, main_keep)
            except OSError:
                pass
        if ent.kind != "prefetch":
            # 已转为播放缓存，状态交给播放流程管理
            self._release_trigger(trigger_key)
            return "playing"
        if ent.status == "complete":
            ent.save_meta(True)
            self._release_trigger(trigger_key)
            return "done"
        if ent.status == "ready":
            complete = ent.bytes_done >= total
            ent.status = "complete" if complete else "ready"
            ent.last_meta_save = time.time()
            ent.save_meta(complete)
            pct = ent.bytes_done * 100 / total if total > 0 else 0
            log.info("PREFETCH 达到阈值，移出任务列表 (%.1f%%) rel=%s", pct, ent.rel_path)
            self._release_trigger(trigger_key)
            return "done"
        stopped = ent.stop.is_set() or job_stopped()
        if ent.failed_chunks == 0 and ent.bytes_done >= total and not stopped:
            ent.status = "complete"
            ent.failed_reason = ""
            ent.last_meta_save = time.time()
            ent.save_meta(True)
            elapsed = max(0.1, time.time() - t0)
            log.info("PREFETCH 完成 total=%.2fGB 用时 %.1fs 平均 %.1fMB/s rel=%s",
                     total / 1073741824, elapsed, total / elapsed / 1048576, ent.rel_path)
            self._release_trigger(trigger_key)
            return "done"
        if stopped and ent.bytes_done > 0:
            # 用户取消或进程退出：已下载的数据保留为可用部分缓存，不算失败
            ent.status = "ready" if ent.bytes_done < total else "complete"
            ent.failed_reason = "已取消"
        else:
            ent.status = "failed"
            ent.failed_reason = "已停止" if stopped else f"{ent.failed_chunks} 个分块下载失败"
        try:
            ent.last_meta_save = time.time()
            ent.save_meta(False)
        except Exception:  # noqa
            pass
        if not stopped:
            log.warning("PREFETCH 未完成 ready=%.1f%% failed_chunks=%d path=%s",
                        ent.bytes_done * 100 / total, ent.failed_chunks, path[-60:])
            with self.lock:
                self.backoff[key] = time.time() + RETRY_COOLDOWN_SEC
        self._release_trigger(trigger_key)
        return "stopped" if stopped else "failed"

    # ---- 手动预缓存（按文件管理：可选择文件夹或单个 STRM 文件，按全部 / 百分比 / 分钟缓存）
    def _jobs_file(self, directory: str | None = None) -> str:
        return JOBS_FILE

    def _task_public(self, task: dict) -> dict:
        return {k: v for k, v in task.items() if not k.startswith("_")}

    def _save_jobs_locked(self, directory: str | None = None):
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            data = [self._task_public(t) for t in self.manual_tasks]
            path = JOBS_FILE
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, path)
        except OSError as e:
            log.warning("保存手动预缓存任务失败: %s", e)

    # ---- 不自动删除标记（文件夹 / 文件）
    @staticmethod
    def _norm_protect_path(path) -> str:
        p = str(path or "").replace("\\", "/").strip("/")
        return "/".join(x for x in p.split("/") if x and x not in (".", ".."))

    def _load_protected(self):
        try:
            with open(PROTECTED_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            items = data if isinstance(data, list) else (data.get("paths") or [])
            self.protected_paths = {
                p for x in items if (p := self._norm_protect_path(x))
            }
        except (OSError, ValueError, AttributeError):
            self.protected_paths = set()

    def _save_protected(self):
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            tmp = PROTECTED_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"paths": sorted(self.protected_paths)}, f, ensure_ascii=False, indent=2)
            os.replace(tmp, PROTECTED_FILE)
        except OSError as e:
            log.warning("保存不自动删除标记失败: %s", e)

    def _protects(self, rel: str) -> bool:
        """文件自身或其任一级父目录被标记不自动删除时返回 True。"""
        norm = self._norm_protect_path(rel)
        if not norm or not self.protected_paths:
            return False
        parts = norm.split("/")
        return any("/".join(parts[:i]) in self.protected_paths for i in range(1, len(parts) + 1))

    def set_protected(self, path: str, protected: bool) -> dict:
        norm = self._norm_protect_path(path)
        if not norm:
            raise ConfigError("路径不能为空")
        with self.jobs_lock:
            if protected:
                self.protected_paths.add(norm)
            else:
                self.protected_paths.discard(norm)
            self._save_protected()
            with self.lock:
                affected = sum(1 for e in self.cache.values() if self._protects(e.rel_path))
        return {"path": norm, "protected": bool(protected), "affected": affected}

    def _new_task_id(self, now: float) -> str:
        self._job_seq += 1
        return f"{int(now * 1000):x}-{self._job_seq:x}"

    def _normalize_manual_task(self, t: dict):
        task = dict(t)
        if not task.get("rel") or not task.get("id"):
            return None
        task.setdefault("name", os.path.basename(str(task["rel"])))
        task.setdefault("mode", "full")
        task.setdefault("value", 0)
        task.setdefault("source", "")
        task.setdefault("source_kind", "")
        task.setdefault("source_label", "")
        task.setdefault("batch", "")
        task.setdefault("url_path", "")
        task.setdefault("target", "")
        task.setdefault("key", "")
        task.setdefault("total", 0)
        task.setdefault("goal", 0)
        task.setdefault("error", "")
        task.setdefault("cached", 0)
        task.setdefault("pause_reason", "")
        task.setdefault("created", time.time())
        task.setdefault("updated", task["created"])
        st = str(task.get("status") or "queued")
        if st in ("queued", "running", "pending"):
            task["status"] = "queued"
        elif st not in ("done", "cancelled", "failed", "paused"):
            task["status"] = "failed"
        task["value"] = int(task.get("value") or 0)
        task["total"] = int(task.get("total") or 0)
        task["goal"] = int(task.get("goal") or 0)
        task["cached"] = int(task.get("cached") or 0)
        task["_stop"] = threading.Event()
        task["_paused"] = False
        task["_running"] = False
        task["_thread"] = None
        task["_run_id"] = None
        task["_run_seq"] = int(task.get("_run_seq") or 0)
        return task

    def _load_manual_jobs(self):
        path = self._jobs_file(self.dir)
        try:
            with open(path, "r", encoding="utf-8") as f:
                raw = json.load(f)
        except OSError:
            raw = []
        except Exception as e:
            log.warning("读取手动预缓存任务失败 %s: %s", path, e)
            raw = []
        tasks: list[dict] = []
        migrated = False
        if isinstance(raw, list):
            if any(isinstance(x, dict) and isinstance(x.get("items"), list) for x in raw):
                # 兼容旧版本「按文件夹分组」的任务文件：拆分为按文件的独立任务
                migrated = True
                for j in raw:
                    if not isinstance(j, dict) or not isinstance(j.get("items"), list):
                        continue
                    jst = str(j.get("status") or "done")
                    for idx, it in enumerate(j["items"]):
                        if not isinstance(it, dict) or not it.get("rel"):
                            continue
                        ist = str(it.get("status") or "pending")
                        if jst in ("queued", "running") and ist in ("pending", "running"):
                            st, err = "queued", ""
                        elif jst == "cancelled" and ist in ("pending", "running"):
                            st, err = "cancelled", ""
                        elif ist == "done":
                            st, err = "done", ""
                        elif ist == "failed":
                            st, err = "failed", str(it.get("error") or "缓存失败")
                        elif ist == "skipped":
                            st, err = "failed", str(it.get("error") or "已跳过")
                        elif jst == "failed":
                            st, err = "failed", str(it.get("error") or j.get("message") or "缓存失败")
                        else:
                            st, err = "failed", str(it.get("error") or "未执行")
                        nt = self._normalize_manual_task({
                            "id": f"{j.get('id', 'old')}-{idx:x}",
                            "rel": it["rel"],
                            "name": os.path.basename(str(it["rel"])),
                            "url_path": it.get("url_path", ""),
                            "target": it.get("target", ""),
                            "key": it.get("key", ""),
                            "mode": j.get("mode", "full"),
                            "value": int(j.get("value") or 0),
                            "source": j.get("source", ""),
                            "status": st,
                            "total": int(it.get("total") or 0),
                            "goal": int(it.get("goal") or 0),
                            "error": err,
                            "cached": 0,
                            "created": j.get("created", time.time()),
                            "updated": j.get("updated", time.time()),
                        })
                        if nt:
                            tasks.append(nt)
            else:
                for t in raw:
                    if isinstance(t, dict):
                        nt = self._normalize_manual_task(t)
                        if nt:
                            tasks.append(nt)
        for t in tasks:
            if not t.get("batch"):
                # 兼容旧版本没有分组字段的任务：同一次创建（id 前缀相同）归为同一组
                t["batch"] = "legacy-" + str(t.get("id") or "").split("-", 1)[0]
            # 进程重启后播放状态已丢失，因播放暂停的任务恢复排队继续缓存
            if t.get("status") == "paused" and t.get("pause_reason") == "playing":
                t["status"] = "queued"
                t["pause_reason"] = ""
                t["_paused"] = False
        with self.lock:
            for t in tasks:
                ent = self.cache.get(t.get("key") or "")
                if ent is not None and t.get("key"):
                    t["cached"] = int(ent.bytes_done)
        with self.jobs_lock:
            self.manual_tasks = tasks
            pruned = self._prune_done_batches_locked()
            if migrated or pruned or any(t.get("status") == "queued" for t in tasks):
                self._save_jobs_locked()
            tasks_left = list(self.manual_tasks)
        if tasks_left:
            pend = sum(1 for t in tasks_left if t.get("status") == "queued")
            log.info("手动预缓存任务已加载: %d 个文件（%d 个继续执行）", len(tasks_left), pend)
        self._schedule_manual_tasks()

    def _schedule_manual_tasks(self):
        started = []
        with self.jobs_lock:
            if self.shutting_down or not self.hub.cfg or not self.hub.cfg.get("cache", {}).get("enabled"):
                return
            limit = max(1, min(16, int(self.hub.cfg["cache"].get("parallel_caches") or 2)))
            active = sum(1 for t in self.manual_tasks if t.get("_running"))
            for t in self.manual_tasks:
                if active >= limit:
                    break
                if t.get("_running") or t.get("status") != "queued":
                    continue
                t["_running"] = True
                if t.get("_stop") is None:
                    t["_stop"] = threading.Event()
                seq = int(t.get("_run_seq") or 0) + 1
                t["_run_seq"] = seq
                t["_run_id"] = seq
                th = threading.Thread(
                    target=self._manual_worker, args=(t, seq),
                    name=f"manual-{str(t.get('id'))[-6:]}", daemon=True,
                )
                t["_thread"] = th
                started.append(th)
                active += 1
        for th in started:
            th.start()
        self._enqueue_manual_size_probes()

    def _enqueue_manual_size_probes(self):
        """为排队/暂停中的手动任务后台探测视频总大小，等待阶段即可显示大小。"""
        if self.shutting_down:
            return
        with self.jobs_lock:
            todo: list[str] = []
            for t in self.manual_tasks:
                tid = str(t.get("id") or "")
                if (tid and tid not in self._probing_ids
                        and t.get("status") in ("queued", "paused")
                        and int(t.get("total") or 0) <= 0
                        and t.get("target") and t.get("url_path")):
                    self._probing_ids.add(tid)
                    todo.append(tid)
            if not todo:
                return
            if not self._probe_workers_started:
                self._probe_workers_started = True
                for i in range(4):
                    threading.Thread(
                        target=self._manual_probe_worker,
                        name=f"manual-probe-{i}", daemon=True,
                    ).start()
        for tid in todo:
            self._probe_q.put(tid)

    def _manual_probe_worker(self):
        while True:
            tid = self._probe_q.get()
            if tid is None:
                return
            try:
                with self.jobs_lock:
                    task = next((t for t in self.manual_tasks if t.get("id") == tid), None)
                    if (task is None or self.shutting_down
                            or task.get("status") not in ("queued", "paused")
                            or int(task.get("total") or 0) > 0):
                        continue
                    target = str(task.get("target") or "")
                    path = str(task.get("url_path") or "")
                    mode = str(task.get("mode") or "full")
                    value = int(task.get("value") or 0)
                if not target or not path:
                    continue
                try:
                    total, _hdrs = probe_upstream(target, path)
                except Exception:  # noqa
                    continue
                if total <= 0:
                    continue
                goal = 0
                if mode == "full":
                    goal = int(total)
                elif mode == "percent":
                    goal = max(1, min(int(total), int(total * value / 100.0 + 0.5)))
                with self.jobs_lock:
                    task = next((t for t in self.manual_tasks if t.get("id") == tid), None)
                    if task is None:
                        continue
                    changed = False
                    if int(task.get("total") or 0) <= 0:
                        task["total"] = int(total)
                        changed = True
                    if goal > 0 and int(task.get("goal") or 0) <= 0:
                        task["goal"] = int(goal)
                        changed = True
                    if changed:
                        task["updated"] = time.time()
                        self._save_jobs_locked()
            finally:
                with self.jobs_lock:
                    self._probing_ids.discard(tid)

    @staticmethod
    def _batch_of(task: dict) -> str:
        return str(task.get("batch") or ("legacy-" + str(task.get("id") or "").split("-", 1)[0]))

    def _prune_done_batches_locked(self) -> int:
        """移除所有文件均已完成的分组（任务完成后直接移出列表）。调用方需持有 jobs_lock。"""
        groups: dict[str, list[dict]] = {}
        for t in self.manual_tasks:
            groups.setdefault(self._batch_of(t), []).append(t)
        drop = {bid for bid, ts in groups.items() if ts and all(t.get("status") == "done" for t in ts)}
        if not drop:
            return 0
        before = len(self.manual_tasks)
        self.manual_tasks = [t for t in self.manual_tasks if self._batch_of(t) not in drop]
        return before - len(self.manual_tasks)

    def _batch_tasks_locked(self, batch_id: str) -> list[dict]:
        return [t for t in self.manual_tasks if self._batch_of(t) == batch_id]

    def _detach_manual_for_key(self, key: str, reason: str = "", stop: bool = True) -> bool:
        """把某个文件移出手动预缓存列表（数据保留）。"""
        if not key:
            return False
        with self.jobs_lock:
            matched = [t for t in self.manual_tasks if t.get("key") == key]
            if not matched:
                return False
            self.manual_tasks = [t for t in self.manual_tasks if t.get("key") != key]
            if stop:
                for t in matched:
                    if t.get("status") == "running" and t.get("_stop") is not None:
                        t["_stop"].set()
            self._prune_done_batches_locked()
            self._save_jobs_locked()
        if reason:
            log.info("%s，移出手动预缓存: %s", reason, matched[0].get("rel", ""))
        return True

    def _pause_manual_for_key(self, key: str, reason: str = "playing") -> int:
        """播放开始后暂停同文件的手动预缓存任务并保留在列表中，播放结束后再继续。"""
        if not key:
            return 0
        changed = 0
        rel = ""
        with self.jobs_lock:
            for t in self.manual_tasks:
                if t.get("key") != key:
                    continue
                st = t.get("status")
                if st not in ("queued", "running"):
                    continue
                t["_paused"] = True
                t["pause_reason"] = reason
                t["status"] = "paused"
                if st == "running":
                    ev = t.get("_stop")
                    if ev is not None:
                        ev.set()
                else:
                    t["_run_id"] = None
                t["updated"] = time.time()
                changed += 1
                rel = rel or str(t.get("rel") or "")
            if changed:
                self._save_jobs_locked()
        if changed:
            log.info("PLAY 开始播放，暂停手动预缓存（保留任务）: %s", rel[-60:])
        return changed

    def _resume_manual_after_play(self, key: str):
        """播放结束后检查因播放暂停的手动任务：已达到目标则完成，否则继续缓存。"""
        if not key:
            return
        with self.lock:
            ent = self.cache.get(key)
            ent_kind = ent.kind if ent is not None else ""
            ent_bytes = int(ent.bytes_done) if ent is not None else 0
            ent_total = int(ent.total) if ent is not None else 0
        if ent_kind == "playing":
            return
        done, resumed = 0, 0
        rel = ""
        now = time.time()
        with self.jobs_lock:
            for t in self.manual_tasks:
                if t.get("key") != key:
                    continue
                if t.get("status") != "paused" or t.get("pause_reason") != "playing":
                    continue
                goal = int(t.get("goal") or 0)
                complete = (goal > 0 and ent_bytes >= goal) or (
                    ent_total > 0 and ent_bytes >= ent_total
                )
                rel = rel or str(t.get("rel") or "")
                if complete:
                    t["_paused"] = False
                    t["pause_reason"] = ""
                    t["status"] = "done"
                    t["cached"] = int(min(ent_bytes, goal) if goal > 0 else ent_bytes)
                    t["error"] = ""
                    done += 1
                else:
                    t["_paused"] = False
                    t["pause_reason"] = ""
                    t["status"] = "queued"
                    t["_run_id"] = None
                    t["_stop"] = threading.Event()
                    resumed += 1
                t["updated"] = now
            if done or resumed:
                self._prune_done_batches_locked()
                self._save_jobs_locked()
        if done:
            log.info("PLAY 结束，手动预缓存已满足目标: %s", rel[-60:])
        if resumed:
            log.info("PLAY 结束，继续未完成的手动预缓存: %s", rel[-60:])
            self._schedule_manual_tasks()

    def _takeover_manual_for_auto(self, key: str, target: str, path: str, reason: str) -> str:
        """自动预取与手动预缓存冲突时移出手动预缓存：
        - 若该文件正在手动缓存：原下载线程直接转为自动预取（返回 continue）
        - 若在排队/探测阶段：停止手动任务，由自动预取重新启动（返回 start）
        - 没有手动任务时返回 none"""
        with self.jobs_lock:
            matched = [t for t in self.manual_tasks if t.get("key") == key]
            if not matched:
                return "none"
            self.manual_tasks = [t for t in self.manual_tasks if t.get("key") != key]
            self._prune_done_batches_locked()
            self._save_jobs_locked()
        res = "start"
        with self.lock:
            ent = self.cache.get(key)
            if ent is not None and ent.kind == "prefetch" and ent.status == "prefetching" and ent.manual:
                ent.manual = False
                ent.goal_bytes = 0
                ent.trigger_reason = reason
                res = "continue"
            else:
                for t in matched:
                    if t.get("status") == "running" and t.get("_stop") is not None:
                        t["_stop"].set()
                if ent is not None and ent.kind == "prefetch":
                    ent.manual = False
                    ent.goal_bytes = 0
                    ent.trigger_reason = reason
        log.info("自动预取与手动预缓存冲突，移出手动预缓存并转为自动预取（%s）: %s",
                 "继续当前下载" if res == "continue" else "重新开始", os.path.basename(unquote(path))[-60:])
        return res

    def browse_strm(self, raw_path: str = "", preview: bool = False) -> dict:
        """浏览 STRM 索引目录（目录 + .strm 文件），供手动预缓存选择目标与 STRM 预览。"""
        root = os.path.normpath(self.hub.cfg["cache"]["strm_root"])
        raw = str(raw_path or "").strip().replace("\\", "/")
        root_f = root.replace("\\", "/")
        if raw == root_f or raw.startswith(root_f.rstrip("/") + "/"):
            rel = raw[len(root_f.rstrip("/")):].strip("/")
        else:
            rel = raw.strip("/")
        parts = [x for x in rel.split("/") if x and x not in (".", "..")]
        rel = "/".join(parts)
        rels = self.index.rel_snapshot()
        prefix = (rel + "/") if rel else ""
        dirs: dict[str, int] = {}
        files: list[str] = []
        for rp in rels:
            if prefix and not rp.startswith(prefix):
                continue
            tail = rp[len(prefix):] if prefix else rp
            if not tail:
                continue
            if "/" in tail:
                name = tail.split("/", 1)[0]
                dirs[name] = dirs.get(name, 0) + 1
            else:
                files.append(rp)
        dirs_sorted = [{"name": n, "rel": prefix + n, "count": dirs[n]} for n in sorted(dirs, key=natkey)]
        files_sorted = sorted(files, key=natkey)
        file_total = len(files_sorted)
        truncated = file_total > 500
        if truncated:
            files_sorted = files_sorted[:500]
        parent = None
        if rel:
            parent = rel.rsplit("/", 1)[0] if "/" in rel else ""
        files_out = []
        if preview and files_sorted:
            idx = self.index
            fps = [idx.fp_for_rel(rp) or os.path.join(root, rp.replace("/", os.sep)) for rp in files_sorted]
            with ThreadPoolExecutor(max_workers=min(24, len(fps)), thread_name_prefix="strm-preview") as ex:
                lines = list(ex.map(_read_strm_line, fps))
            with self.lock:
                cache_by_path = {ent.path: ent for ent in self.cache.values()}
            for rp, line in zip(files_sorted, lines):
                try:
                    p = urlsplit(line).path if line else ""
                except ValueError:
                    p = ""
                ent = cache_by_path.get(p) or cache_by_path.get(idx.url_for(idx.fp_for_rel(rp) or "") or "")
                files_out.append({
                    "name": os.path.basename(rp),
                    "rel": rp,
                    "display": display_title(rp, self.proxy_state.titles),
                    "url": line,
                    "cached_pct": round(ent.bytes_done * 100 / ent.total, 1) if ent and ent.total > 0 else 0,
                    "cached": ent is not None,
                })
        else:
            files_out = [{"name": os.path.basename(rp), "rel": rp,
                          "display": display_title(rp, self.proxy_state.titles)} for rp in files_sorted]
        return {
            "root": os.path.abspath(root),
            "path": rel,
            "parent": parent,
            "dirs": dirs_sorted,
            "files": files_out,
            "file_total": file_total,
            "truncated": truncated,
            "strm_total": len(rels),
            "preview": preview,
        }

    def _manual_target_for(self, url_path: str, url_port: int = 0) -> str:
        routes = [
            r for r in self.hub.cfg.get("routes", [])
            if r.get("enabled") and r.get("target")
        ]
        if not routes:
            return ""
        preferred = [r for r in routes if r.get("cache_play")] or routes
        if url_port:
            for r in preferred:
                if int(r.get("listen") or 0) == int(url_port):
                    return r["target"]
            for r in routes:
                if int(r.get("listen") or 0) == int(url_port):
                    return r["target"]
        return preferred[0]["target"]

    def start_manual_cache(self, source: str, mode: str, value=0, sources=None, auto_tag: str = "") -> dict:
        c = self.hub.cfg["cache"]
        if not c["enabled"]:
            raise ConfigError("缓存已关闭，请先在「缓存与预取」中开启播放缓存")
        root = os.path.normpath(c["strm_root"])
        root_real = os.path.realpath(root)
        raw_list: list[str] = []
        if isinstance(sources, (list, tuple)):
            raw_list = [str(x or "").strip() for x in sources]
        if not raw_list:
            raw_list = [str(source or "").strip()]
        dedup_raw: list[str] = []
        seen_raw: set[str] = set()
        for x in raw_list:
            if x and x not in seen_raw:
                seen_raw.add(x)
                dedup_raw.append(x)
        raw_list = dedup_raw
        if not raw_list:
            raise ConfigError("请选择要缓存的文件夹或 STRM 文件")
        mode = str(mode or "").strip().lower()
        if mode not in ("full", "percent", "minutes", "index"):
            raise ConfigError("缓存方式无效，仅支持全部 / 百分比 / 分钟 / 文件索引")
        if mode in ("full", "index"):
            value = 0
        else:
            sv = str(value if value is not None else "").strip()
            if not sv.isdigit():
                raise ConfigError("缓存数值必须是正整数")
            value = int(sv)
            if mode == "percent" and not (1 <= value <= 100):
                raise ConfigError("缓存百分比需在 1~100 之间")
            if mode == "minutes" and not (1 <= value <= 1440):
                raise ConfigError("缓存时长（分钟）需在 1~1440 之间")
        files: list[str] = []
        seen_files: set[str] = set()
        picked_rels: list[str] = []
        picked_kinds: list[str] = []
        for raw in raw_list:
            if os.path.isabs(raw):
                abs_path = os.path.normpath(raw)
            else:
                abs_path = os.path.normpath(os.path.join(root, raw.lstrip("/")))
            real = os.path.realpath(abs_path)
            if real != root_real and not real.startswith(root_real + os.sep):
                raise ConfigError("路径必须在 STRM 索引目录内")
            if not os.path.exists(real):
                raise ConfigError("路径不存在")
            rel_real = os.path.relpath(real, root_real).replace("\\", "/")
            rel_rel = "" if rel_real == "." else rel_real
            if os.path.isdir(real):
                picked_kinds.append("dir")
                picked_rels.append(rel_rel)
                for dp, dns, fns in os.walk(real):
                    dns.sort(key=natkey)
                    for fn in fns:
                        if fn.lower().endswith(".strm"):
                            fp = os.path.join(dp, fn)
                            if fp not in seen_files:
                                seen_files.add(fp)
                                files.append(fp)
            elif os.path.isfile(real):
                if not real.lower().endswith(".strm"):
                    raise ConfigError("请选择 .strm 文件或文件夹")
                picked_kinds.append("file")
                picked_rels.append(rel_rel)
                if real not in seen_files:
                    seen_files.add(real)
                    files.append(real)
            else:
                raise ConfigError("不支持的路径类型")
        if not files:
            raise ConfigError("所选位置没有 .strm 文件")
        files.sort(key=lambda fp: natkey(os.path.relpath(fp, root).replace("\\", "/")))
        if len(raw_list) == 1:
            source_kind = picked_kinds[0]
            source_rel = picked_rels[0]
            source_label = ""
        else:
            source_kind = "multi"
            source_rel = picked_rels[0]
            source_label = f"{picked_rels[0]} 等 {len(raw_list)} 项" if picked_rels[0] else f"已选 {len(raw_list)} 项"
        idx = self.index
        items: list[dict] = []
        for fp in files:
            rel = os.path.relpath(fp, root_real).replace("\\", "/")
            # 索引中的路径基于配置的 strm_root；通过相对路径反查，避免 realpath 改变前缀导致找不到
            idx_fp = idx.fp_for_rel(rel) or os.path.join(root, rel.replace("/", os.sep))
            url_path = idx.url_for(idx_fp)
            item = {
                "rel": rel,
                "url_path": url_path or "",
                "target": "",
                "key": "",
                "status": "queued",
                "error": "",
            }
            if not url_path:
                item["status"] = "failed"
                item["error"] = "STRM 文件为空或无法解析"
            else:
                target = self._manual_target_for(url_path, idx.port_for(idx_fp))
                if not target:
                    item["status"] = "failed"
                    item["error"] = "没有可用的 STRM 路由目标（请确认已配置并启用路由）"
                else:
                    item["target"] = target
                    item["key"] = cache_key(target, url_path)
            items.append(item)
        if all(it.get("status") == "failed" for it in items):
            raise ConfigError(items[0].get("error") or "没有可缓存的 STRM 文件")
        if auto_tag:
            source_kind = "auto"
            source_label = "STRM 新增自动预缓存"
        now = time.time()
        created: list[dict] = []
        with self.jobs_lock:
            batch_id = self._new_task_id(now)
            for it in items:
                key = it.get("key") or ""
                if key:
                    old = [t for t in self.manual_tasks if t.get("key") == key]
                    if any(t.get("status") in ("queued", "running", "paused") for t in old):
                        continue
                    if old:
                        self.manual_tasks = [t for t in self.manual_tasks if t.get("key") != key]
                task = {
                    "id": self._new_task_id(now),
                    "batch": batch_id,
                    "rel": it["rel"],
                    "name": os.path.basename(it["rel"]),
                    "url_path": it.get("url_path", ""),
                    "target": it.get("target", ""),
                    "key": key,
                    "mode": mode,
                    "value": value,
                    "source": source_rel,
                    "source_kind": source_kind,
                    "source_label": source_label,
                    "status": it.get("status", "queued"),
                    "total": 0,
                    "goal": 0,
                    "error": it.get("error", ""),
                    "cached": 0,
                    "pause_reason": "",
                    "created": now,
                    "updated": now,
                    "_stop": threading.Event(),
                    "_running": False,
                    "_thread": None,
                    "_run_id": None,
                    "_run_seq": 0,
                }
                created.append(task)
            if not created:
                raise ConfigError("所选文件已在手动预缓存列表中")
            self.manual_tasks.extend(created)
            self._prune_done_batches_locked()
            # 已取消/失败的记录最多保留 200 条（已完成分组会自动移出）
            finished = [t for t in self.manual_tasks if t.get("status") in ("done", "cancelled", "failed")]
            if len(finished) > 200:
                drop = {id(t) for t in finished[: len(finished) - 200]}
                self.manual_tasks = [t for t in self.manual_tasks if id(t) not in drop]
            self._save_jobs_locked()
        log.info("手动预缓存已创建: source=%s mode=%s value=%s files=%d",
                 source_label or source_rel or "/", mode, value, len(created))
        self._schedule_manual_tasks()
        with self.jobs_lock:
            return {"count": len(created), "batch": batch_id, "tasks": [self._task_public(t) for t in created]}

    def cancel_manual_job(self, task_id: str) -> dict:
        with self.jobs_lock:
            task = next((t for t in self.manual_tasks if t.get("id") == task_id), None)
            if task is None:
                raise ConfigError("任务不存在")
            st = task.get("status")
            if st in ("queued", "paused"):
                task["_paused"] = False
                task["_run_id"] = None
                task["pause_reason"] = ""
                task["status"] = "cancelled"
                task["error"] = ""
                task["updated"] = time.time()
                self._save_jobs_locked()
            elif st == "running":
                task["_paused"] = False
                task["pause_reason"] = ""
                ev = task.get("_stop")
                if ev is not None:
                    ev.set()
                task["updated"] = time.time()
                self._save_jobs_locked()
            return self._task_public(task)

    def pause_manual_job(self, task_id: str) -> dict:
        with self.jobs_lock:
            task = next((t for t in self.manual_tasks if t.get("id") == task_id), None)
            if task is None:
                raise ConfigError("任务不存在")
            if task.get("status") not in ("queued", "running"):
                raise ConfigError("仅可暂停等待中或缓存中的任务")
            task["_paused"] = True
            task["pause_reason"] = ""
            task["status"] = "paused"
            ev = task.get("_stop")
            if ev is not None:
                ev.set()
            task["updated"] = time.time()
            self._save_jobs_locked()
            return self._task_public(task)

    def resume_manual_job(self, task_id: str) -> dict:
        with self.jobs_lock:
            task = next((t for t in self.manual_tasks if t.get("id") == task_id), None)
            if task is None:
                raise ConfigError("任务不存在")
            if task.get("status") != "paused":
                raise ConfigError("仅可继续已暂停的任务")
            if task.get("pause_reason") == "playing":
                raise ConfigError("该文件正在播放，播放结束后会自动继续")
            task["_paused"] = False
            task["pause_reason"] = ""
            task["status"] = "queued"
            task["_run_id"] = None  # 使仍在退出的旧线程结果失效
            task["_stop"] = threading.Event()  # 每次续传使用全新的停止事件
            task["updated"] = time.time()
            self._save_jobs_locked()
            running = bool(task.get("_running"))
            pub = self._task_public(task)
        # 旧线程尚在退出时，由 _manual_worker 的 finally 自动重新调度
        if not running:
            self._schedule_manual_tasks()
        return pub

    @staticmethod
    def _reset_failed_task_locked(task: dict):
        """把失败任务重置为排队状态，保留已缓存数据以便从断点续传。"""
        task["status"] = "queued"
        task["error"] = ""
        task["pause_reason"] = ""
        task["_paused"] = False
        task["_run_id"] = None  # 使旧线程结果失效
        task["_stop"] = threading.Event()
        task["updated"] = time.time()

    def retry_manual_job(self, task_id: str) -> dict:
        with self.jobs_lock:
            task = next((t for t in self.manual_tasks if t.get("id") == task_id), None)
            if task is None:
                raise ConfigError("任务不存在")
            if task.get("status") != "failed":
                raise ConfigError("仅可重试失败的任务")
            self._reset_failed_task_locked(task)
            self._save_jobs_locked()
            running = bool(task.get("_running"))
            pub = self._task_public(task)
        if not running:
            self._schedule_manual_tasks()
        return pub

    def retry_manual_batch(self, batch_id: str) -> dict:
        if not batch_id:
            raise ConfigError("任务不存在")
        count = 0
        with self.jobs_lock:
            tasks = self._batch_tasks_locked(batch_id)
            if not tasks:
                raise ConfigError("任务不存在")
            for t in tasks:
                if t.get("status") != "failed":
                    continue
                self._reset_failed_task_locked(t)
                count += 1
            if not count:
                raise ConfigError("没有失败的任务")
            self._save_jobs_locked()
        self._schedule_manual_tasks()
        return {"batch": batch_id, "count": count}

    def delete_manual_job(self, task_id: str) -> dict:
        with self.jobs_lock:
            task = next((t for t in self.manual_tasks if t.get("id") == task_id), None)
            if task is None:
                raise ConfigError("任务不存在")
            if task.get("status") in ("queued", "running", "paused"):
                raise ConfigError("任务仍在进行，请先取消")
            self.manual_tasks = [t for t in self.manual_tasks if t.get("id") != task_id]
            self._prune_done_batches_locked()
            self._save_jobs_locked()
        return {"id": task_id}

    # ---- 按「添加任务」分组整体暂停 / 继续 / 取消 / 移除
    def pause_manual_batch(self, batch_id: str) -> dict:
        if not batch_id:
            raise ConfigError("任务不存在")
        changed = 0
        with self.jobs_lock:
            tasks = self._batch_tasks_locked(batch_id)
            if not tasks:
                raise ConfigError("任务不存在")
            for t in tasks:
                if t.get("status") in ("queued", "running"):
                    t["_paused"] = True
                    t["pause_reason"] = ""
                    t["status"] = "paused"
                    ev = t.get("_stop")
                    if ev is not None:
                        ev.set()
                    t["updated"] = time.time()
                    changed += 1
            if not changed:
                raise ConfigError("任务已暂停或已结束")
            self._save_jobs_locked()
        return {"batch": batch_id, "count": changed}

    def resume_manual_batch(self, batch_id: str) -> dict:
        if not batch_id:
            raise ConfigError("任务不存在")
        changed = 0
        with self.jobs_lock:
            tasks = self._batch_tasks_locked(batch_id)
            if not tasks:
                raise ConfigError("任务不存在")
            skipped_playing = 0
            for t in tasks:
                if t.get("status") == "paused":
                    if t.get("pause_reason") == "playing":
                        # 因播放暂停的任务在播放结束后自动继续，此处不重复启动
                        skipped_playing += 1
                        continue
                    t["_paused"] = False
                    t["pause_reason"] = ""
                    t["status"] = "queued"
                    t["_run_id"] = None  # 旧线程结果失效，由新一次运行接管
                    t["_stop"] = threading.Event()
                    t["updated"] = time.time()
                    changed += 1
            if not changed:
                if skipped_playing:
                    raise ConfigError("任务正在播放中，播放结束后会自动继续")
                raise ConfigError("没有已暂停的任务")
            self._save_jobs_locked()
        self._schedule_manual_tasks()
        return {"batch": batch_id, "count": changed}

    def cancel_manual_batch(self, batch_id: str) -> dict:
        if not batch_id:
            raise ConfigError("任务不存在")
        changed = 0
        with self.jobs_lock:
            tasks = self._batch_tasks_locked(batch_id)
            if not tasks:
                raise ConfigError("任务不存在")
            for t in tasks:
                st = t.get("status")
                if st in ("queued", "paused"):
                    t["_paused"] = False
                    t["_run_id"] = None
                    t["pause_reason"] = ""
                    t["status"] = "cancelled"
                    t["error"] = ""
                    t["updated"] = time.time()
                    changed += 1
                elif st == "running":
                    t["_paused"] = False
                    t["pause_reason"] = ""
                    ev = t.get("_stop")
                    if ev is not None:
                        ev.set()
                    t["updated"] = time.time()
                    changed += 1
            if not changed:
                raise ConfigError("没有可取消的任务")
            self._save_jobs_locked()
        return {"batch": batch_id, "count": changed}

    def delete_manual_batch(self, batch_id: str) -> dict:
        if not batch_id:
            raise ConfigError("任务不存在")
        with self.jobs_lock:
            tasks = self._batch_tasks_locked(batch_id)
            if not tasks:
                raise ConfigError("任务不存在")
            if any(t.get("status") in ("queued", "running") for t in tasks):
                raise ConfigError("任务仍在进行，请先取消")
            for t in tasks:
                t["_run_id"] = None
                t["_paused"] = False
                ev = t.get("_stop")
                if ev is not None:
                    ev.set()
            self.manual_tasks = [t for t in self.manual_tasks if self._batch_of(t) != batch_id]
            self._save_jobs_locked()
        return {"batch": batch_id, "count": len(tasks)}

    def _manual_worker(self, task: dict, token: int = 0):
        stop = task.get("_stop")
        try:
            with self.jobs_lock:
                if (self.shutting_down or task not in self.manual_tasks
                        or task.get("status") != "queued"
                        or task.get("_run_id") != token):
                    return
                task["status"] = "running"
                task["error"] = ""
                task["updated"] = time.time()
                self._save_jobs_locked()
            result = self._run_manual_task(task)
            key = task.get("key") or ""
            with self.lock:
                ent = self.cache.get(key) if key else None
                ent_bytes = int(ent.bytes_done) if ent is not None else 0
            with self.jobs_lock:
                if task not in self.manual_tasks:
                    return
                if task.get("_run_id") != token:
                    return
                if self.shutting_down:
                    task["status"] = "queued"
                    task["updated"] = time.time()
                    self._save_jobs_locked()
                    return
                st = str(result.get("status") or "failed")
                task["total"] = int(result.get("total") or task.get("total") or 0)
                task["goal"] = int(result.get("goal") or task.get("goal") or 0)
                if stop is not None and stop.is_set():
                    if task.get("_paused"):
                        task["status"] = "paused"
                    else:
                        task["status"] = "cancelled"
                        task["pause_reason"] = ""
                    task["error"] = ""
                elif st == "done":
                    task["status"] = "done"
                    task["pause_reason"] = ""
                    task["error"] = ""
                elif st == "stopped":
                    task["status"] = "failed"
                    task["error"] = "已被停止"
                elif st == "skipped":
                    task["status"] = "failed"
                    task["error"] = result.get("message") or "已跳过"
                else:
                    task["status"] = "failed"
                    task["error"] = result.get("message") or "缓存失败"
                task["cached"] = ent_bytes
                task["updated"] = time.time()
                self._save_jobs_locked()
                if task.get("status") == "done" and self._prune_done_batches_locked():
                    # 整组全部完成：自动移出列表
                    self._save_jobs_locked()
                    log.info("手动预缓存任务已完成并移出: batch=%s rel=%s", task.get("batch"), task.get("rel"))
                else:
                    log.info("手动预缓存文件结束: id=%s status=%s rel=%s", task.get("id"), task.get("status"), task.get("rel"))
        except Exception as e:  # noqa
            log.warning("手动预缓存任务异常 %s: %s", task.get("id"), e)
            with self.jobs_lock:
                if task in self.manual_tasks and not self.shutting_down and task.get("_run_id") == token:
                    task["status"] = "failed"
                    task["error"] = str(e)
                    task["updated"] = time.time()
                    self._save_jobs_locked()
        finally:
            with self.jobs_lock:
                task["_running"] = False
                task["_thread"] = None
            self._schedule_manual_tasks()

    def _run_manual_task(self, task: dict) -> dict:
        target = task.get("target") or ""
        path = task.get("url_path") or ""
        key = task.get("key") or cache_key(target, path)
        task["key"] = key
        mode = task.get("mode") or "full"
        value = int(task.get("value") or 0)
        if not target or not path:
            return {"status": "failed", "message": "STRM 文件为空或无法解析"}
        if not self.hub.cfg["cache"]["enabled"]:
            return {"status": "failed", "message": "缓存已关闭"}
        stop = task.get("_stop")
        try:
            total, hdrs = probe_upstream(target, path)
        except Exception as e:  # noqa
            return {"status": "failed", "message": f"无法访问源站: {e}"}
        if total <= 0:
            return {"status": "failed", "message": "无法获取文件大小"}
        index_plan = None
        if mode == "index":
            chunk_size = max(1024, CHUNK_SIZE_MB * 1048576)
            index_plan = locate_index_plan(target, path, total, hdrs, chunk_size)
            n_chunks = (total + chunk_size - 1) // chunk_size
            index_chunks = index_chunks_for_plan(index_plan, total, chunk_size, n_chunks)
            goal = sum(min(total, (i + 1) * chunk_size) - i * chunk_size for i in index_chunks)
        elif mode == "full":
            goal = int(total)
        elif mode == "percent":
            goal = max(1, min(int(total), int(total * value / 100.0 + 0.5)))
        else:
            with self.lock:
                dur = float(self.durations.get(key, 0.0) or 0.0)
            if dur <= 0:
                try:
                    dur = probe_duration(target, path, total)
                except Exception:  # noqa
                    dur = 0.0
            if dur > 0:
                with self.lock:
                    self.durations[key] = dur
            if dur <= 0:
                return {"status": "failed", "total": int(total), "message": "无法获取视频时长，不能按分钟缓存"}
            goal = int(total) if value * 60 >= dur else max(1, int(total * min(1.0, value * 60.0 / dur)))
        task["total"] = int(total)
        task["goal"] = int(goal)
        with self.jobs_lock:
            if task in self.manual_tasks:
                task["updated"] = time.time()
                self._save_jobs_locked()
        reason = f"手动预缓存:{mode}"
        try:
            res = self._prefetch_runner(
                target, path, reason, None, goal_bytes=goal, manual=True,
                probe=(total, hdrs), stop_event=stop,
                index_only=(mode == "index"), index_plan=index_plan,
            )
        except Exception as e:  # noqa
            with self.lock:
                ent = self.cache.get(key)
                if ent is not None and ent.status == "prefetching":
                    ent.status = "failed"
                    ent.failed_reason = str(e)
                    try:
                        ent.save_meta(False)
                    except Exception:  # noqa
                        pass
            return {"status": "failed", "total": int(total), "goal": int(goal), "message": f"缓存失败: {e}"}
        if res == "done":
            return {"status": "done", "total": int(total), "goal": int(goal)}
        if res.startswith("skipped:"):
            return {"status": "skipped", "total": int(total), "goal": int(goal), "message": res.split(":", 1)[1]}
        if res == "stopped":
            if stop is not None and stop.is_set():
                return {"status": "stopped", "total": int(total), "goal": int(goal), "message": "已取消"}
            if self.shutting_down:
                return {"status": "stopped", "total": int(total), "goal": int(goal), "message": ""}
            return {"status": "failed", "total": int(total), "goal": int(goal), "message": "已被停止"}
        if res == "playing":
            return {"status": "skipped", "total": int(total), "goal": int(goal), "message": "正在播放"}
        with self.lock:
            ent = self.cache.get(key)
            msg = ent.failed_reason if ent is not None and ent.failed_reason else "部分分块下载失败"
        return {"status": "failed", "total": int(total), "goal": int(goal), "message": msg}

    def prepare_shutdown(self):
        """进程退出前保存所有缓存元数据与手动任务进度，重启后继续保留与续传。"""
        self.shutting_down = True
        with self.lock:
            active = [e for e in self.cache.values() if e.status == "prefetching"]
            for e in active:
                e.stop.set()
            entries = list(self.cache.values())
        with self.jobs_lock:
            for task in self.manual_tasks:
                ev = task.get("_stop")
                if ev is not None and task.get("status") in ("queued", "running"):
                    ev.set()
            self._save_jobs_locked()
        time.sleep(0.35)
        for ent in entries:
            try:
                if ent.kind == "playing" or ent.status == "prefetching" or ent.status == "ready" or ent.status == "complete":
                    ent.save_meta(ent.status == "complete")
            except Exception:  # noqa
                pass

    # ---- serving play requests
    # ---- STRM 路由转发模块：播放路径缓存
    def serve_play(self, handler: "GatewayHandler", route: dict, rest: str, head_only: bool):
        """STRM 路由转发：仅对 cache.play_prefix 下的播放路径启用缓存。"""
        path = rest.split("?", 1)[0]
        target = route["target"]
        self._serve_play(handler, target, rest, cache_key(target, path), None, head_only)

    # ---- 媒体库反向代理模块：播放流缓存
    def serve_proxy_play(self, handler: "GatewayHandler", proxy: dict, rest: str, head_only: bool):
        """媒体库反代：STRM 播放流解析为底层 STRM 地址后复用 STRM 路由缓存；
        媒体库本地磁盘等不在 STRM 索引中的媒体直接透传给媒体库（保留认证头等全部请求头）。"""
        path = rest.split("?", 1)[0]
        target = proxy["target"]
        item = media_proxy.stream_item(path)
        if item is not None:
            self.remember_proxy_auth(target, handler)
            resolved = self.resolve_proxy_stream(target, item, proxy)
            if resolved is None:
                # 本地磁盘媒体（或解析失败的条目）：直接透传，不写入缓存/预取，也不占用播放缓存空间
                try:
                    stream_http(handler, proxy, rest, proxy.get("prefix", "/"))
                except (BrokenPipeError, ConnectionResetError) as e:
                    log.debug("媒体库本地流中断 path=%s: %s", rest[-40:], e)
                except Exception as e:  # noqa
                    log.warning("媒体库本地流透传失败 path=%s: %s", rest[-60:], e)
                    try:
                        if not handler._headers_sent:
                            handler._send_json(502, {"error": f"上游不可达: {e}", "target": target})
                    except Exception:
                        pass
                return
            target, upstream_rest, _fp = resolved
            key = cache_key(target, upstream_rest)
            self._serve_play(handler, target, upstream_rest, key, None, head_only)
            return
        try:
            stream_http(handler, proxy, rest, proxy.get("prefix", "/"))
        except (BrokenPipeError, ConnectionResetError) as e:
            log.debug("媒体库流中断 path=%s: %s", rest[-40:], e)
        except Exception as e:  # noqa
            log.warning("媒体库流透传失败 path=%s: %s", rest[-60:], e)
            try:
                if not handler._headers_sent:
                    handler._send_json(502, {"error": f"上游不可达: {e}", "target": target})
            except Exception:
                pass

    def _serve_play(self, handler: "GatewayHandler", target: str, upstream_rest: str,
                    key: str, track_path: str | None, head_only: bool):
        """按缓存 key 命中本地缓存或回源透传（边播边缓存），供 STRM 路由与媒体库反代共用。"""
        ent = None
        with self.lock:
            ent = self.cache.get(key)
            if ent is not None:
                ent.last_access = time.time()
                ent.readers += 1
        if ent is not None and os.path.isfile(ent.data_path):
            try:
                self._serve_cached(handler, ent, head_only)
            except (BrokenPipeError, ConnectionResetError) as e:
                log.debug("缓存流中断 path=%s: %s", upstream_rest[-40:], e)
            except OSError as e:
                log.warning("缓存读取失败 path=%s: %s", upstream_rest[-40:], e)
                try:
                    if not handler._headers_sent:
                        handler._send_json(502, {"error": f"缓存读取失败: {e}"})
                except Exception:
                    pass
            finally:
                with self.lock:
                    ent.readers -= 1
            return
        if ent is not None:
            ent.removed = True
            ent.stop.set()
            with self.lock:
                if self.cache.get(key) is ent:
                    self.cache.pop(key, None)
            for fp0 in (ent.meta_path, ent.sidecar_path):
                try:
                    os.unlink(fp0)
                except OSError:
                    pass
            log.info("CACHE 缓存文件缺失，按新任务重新拉取: %s", ent.rel_path)
        try:
            self._stream_passthrough(handler, target, upstream_rest, head_only, track=not head_only,
                                     cache_key_override=key, cache_path=track_path)
        except (BrokenPipeError, ConnectionResetError) as e:
            log.debug("play 透传中断 path=%s: %s", upstream_rest[-40:], e)
        except Exception as e:  # noqa
            log.warning("play 透传失败 path=%s: %s", upstream_rest[-60:], e)
            try:
                if not handler._headers_sent:
                    handler._send_json(502, {"error": f"上游不可达: {e}", "target": target})
            except Exception:
                pass

    def _open_sidecar_fd(self, ent: CacheEntry, writable: bool = True) -> int:
        try:
            os.makedirs(ent.meta_dir, exist_ok=True)
            if writable:
                return os.open(ent.sidecar_path, os.O_RDWR | os.O_CREAT, 0o600)
            return os.open(ent.sidecar_path, os.O_RDONLY)
        except OSError:
            return -1

    def _cache_write_bytes(self, ent: CacheEntry, fd: int, sfd: int, off: int, block: bytes) -> int:
        """按分块存放位置写入主缓存文件或索引 sidecar，返回（可能新打开的）sidecar fd。"""
        if not block:
            return sfd
        cs = ent.chunk_size
        done = 0
        while done < len(block):
            cur = off + done
            cid = cur // cs
            seg = min(len(block) - done, (cid + 1) * cs - cur)
            if cid in ent.sidecar_chunks:
                if sfd < 0:
                    sfd = self._open_sidecar_fd(ent, True)
                    if sfd < 0:
                        raise OSError("无法打开索引暂存文件")
                tfd = sfd
            else:
                tfd = fd
            n = os.pwrite(tfd, block[done:done + seg], cur)
            done += n
        return sfd

    def _stream_passthrough(self, handler: "GatewayHandler", target: str, path_with_query: str,
                            head_only: bool, track: bool = True,
                            cache_key_override: str | None = None, cache_path: str | None = None):
        client = client_addr(handler)
        ua = handler.headers.get("User-Agent", UA_DEFAULT)
        req_headers = {"User-Agent": ua}
        rng = handler.headers.get("Range")
        if rng:
            req_headers["Range"] = rng
        conn = None
        sid = 0
        key = ""
        ent = None
        fd = -1
        sfd = -1
        try:
            conn, resp = open_upstream(target, "HEAD" if head_only else "GET", path_with_query, req_headers, READ_TIMEOUT)
            if resp is None:
                raise RuntimeError("upstream unavailable")
            status = resp.status
            cr = resp.getheader("Content-Range")
            total = 0
            start = 0
            end = -1
            if status == 206 and cr:
                m = re.match(r"bytes\s+(\d+)-(\d+)/(\d+)", cr)
                if m:
                    start, end, total = int(m.group(1)), int(m.group(2)), int(m.group(3))
            elif status == 200:
                cl = resp.getheader("Content-Length")
                if cl and cl.isdigit():
                    total = int(cl)
                    end = total - 1
            hdrs = {k: resp.getheader(k) for k in KEEP_UPSTREAM_HEADERS}
            handler.send_response(status)
            for k, v in resp.getheaders():
                if k.lower() in PLAY_SKIP:
                    continue
                handler.send_header(k, v)
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler._headers_sent = True
            if head_only:
                return
            raw_path = path_with_query.split("?", 1)[0]
            key = cache_key_override or cache_key(target, raw_path)
            track_path = cache_path if cache_path is not None else raw_path
            if track and total > 0 and end >= start:
                sid = self._stream_begin(key, target, track_path, total, start, end - start + 1, client, detect_player(ua))
                if sid:
                    ent = self._ensure_playing(key, target, track_path, total, hdrs, start)
                    if ent is not None:
                        try:
                            fd = os.open(ent.data_path, os.O_RDWR)
                        except OSError as e:
                            log.warning("播放缓存文件无法写入 %s: %s", ent.rel_path, e)
                            fd = -1
            sent = 0
            last_ts = 0.0
            last_bytes = 0
            while True:
                block = resp_read(resp, STREAM_BLOCK)
                if not block:
                    break
                handler.wfile.write(block)
                if fd >= 0 and ent is not None:
                    off = start + sent
                    try:
                        sfd = self._cache_write_bytes(ent, fd, sfd, off, block)
                        ent.mark_written(off, len(block))
                        ent.last_access = time.time()
                    except OSError as e:
                        log.warning("播放缓存写入失败 %s: %s", ent.rel_path, e)
                        for fd0 in (fd, sfd):
                            if fd0 >= 0:
                                try:
                                    os.close(fd0)
                                except OSError:
                                    pass
                        fd = sfd = -1
                sent += len(block)
                if sid:
                    now = time.time()
                    if now - last_ts >= 0.25 or sent - last_bytes >= 262144:
                        last_ts = now
                        last_bytes = sent
                        self._stream_update(key, sid, sent)
            if sid:
                self._stream_update(key, sid, sent)
        finally:
            for fd0 in (fd, sfd):
                if fd0 >= 0:
                    try:
                        os.close(fd0)
                    except OSError:
                        pass
            if sid:
                self._stream_end(key, sid)
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _serve_cached(self, handler: "GatewayHandler", ent: CacheEntry, head_only: bool):
        total = ent.total
        r = parse_range_header(handler.headers.get("Range"), total)
        if r is None:
            handler.close_connection = True
            handler.send_response(416)
            handler.send_header("Content-Range", f"bytes */{total}")
            handler.send_header("Content-Length", "0")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler._headers_sent = True
            return
        start, end = r
        partial = not (start == 0 and end == total - 1)
        client = client_addr(handler)
        player = detect_player(handler.headers.get("User-Agent", ""))
        handler.send_response(206 if partial else 200)
        ctype = ent.headers.get("Content-Type") or "application/octet-stream"
        handler.send_header("Content-Type", ctype)
        for k in ("Content-Disposition", "ETag", "Last-Modified"):
            v = ent.headers.get(k)
            if v:
                handler.send_header(k, v)
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Content-Length", str(end - start + 1))
        if partial:
            handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
        xcache = "PLAY" if ent.kind == "playing" else ("HIT" if ent.status == "complete" else "PARTIAL")
        handler.send_header("X-Cache", xcache)
        handler.send_header("Connection", "close")
        handler.end_headers()
        handler._headers_sent = True
        if head_only:
            return
        sid = self._stream_begin(ent.key, ent.target, ent.path, total, start, end - start + 1, client, player)
        if sid:
            ent2 = self._ensure_playing(ent.key, ent.target, ent.path, total, ent.headers, start)
            if ent2 is not None:
                ent = ent2
        try:
            fd = os.open(ent.data_path, os.O_RDWR)
            writable = True
        except OSError:
            fd = os.open(ent.data_path, os.O_RDONLY)
            writable = False
        sfd = -1
        if ent.sidecar_chunks or os.path.exists(ent.sidecar_path):
            sfd = self._open_sidecar_fd(ent, writable)
            if sfd < 0 and writable:
                sfd = self._open_sidecar_fd(ent, False)
        pos = start
        local_bytes = 0
        up_bytes = 0
        written = 0
        last_ts = time.time()
        last_bytes = 0
        ua = handler.headers.get("User-Agent", UA_DEFAULT)

        def tee(at: int, block: bytes):
            nonlocal writable, sfd
            if not writable:
                return
            try:
                sfd = self._cache_write_bytes(ent, fd, sfd, at, block)
                ent.mark_written(at, len(block))
            except OSError as e:
                writable = False
                log.warning("播放缓存写入失败 %s: %s", ent.rel_path, e)

        try:
            while pos <= end:
                cid = pos // ent.chunk_size
                cend = min(end, (cid + 1) * ent.chunk_size - 1)
                local_ready = cid < len(ent.ready) and ent.ready[cid]
                if not local_ready:
                    # 后台整集拉取正在下载同一分块：等它写完本地再决定是否回源，
                    # 避免与后台并发重复下载同一段数据、互相抢占上游带宽
                    chunk_ev = ent.inflight.get(cid)
                    if chunk_ev is not None:
                        try:
                            chunk_ev.wait(timeout=15)
                        except Exception:  # noqa
                            pass
                        local_ready = cid < len(ent.ready) and ent.ready[cid]
                if local_ready and cid in ent.sidecar_chunks and sfd < 0:
                    sfd = self._open_sidecar_fd(ent, False)
                    if sfd < 0:
                        local_ready = False
                if local_ready:
                    rfd = sfd if cid in ent.sidecar_chunks else fd
                    off = pos
                    while off <= cend:
                        block = os.pread(rfd, min(STREAM_BLOCK, cend - off + 1), off)
                        if not block:
                            raise OSError("short local read")
                        handler.wfile.write(block)
                        off += len(block)
                        written += len(block)
                        local_bytes += len(block)
                        now = time.time()
                        if now - last_ts >= 0.25 or written - last_bytes >= 262144:
                            last_ts = now
                            last_bytes = written
                            ent.last_access = now
                            ent.last_stream_ts = now
                            self._stream_update(ent.key, sid, written)
                    pos = cend + 1
                else:
                    conn = None
                    try:
                        conn, resp = open_upstream(
                            ent.target, "GET", ent.path,
                            {"Range": f"bytes={pos}-{cend}", "User-Agent": ua},
                            READ_TIMEOUT,
                        )
                        if resp is None or resp.status not in (200, 206):
                            raise RuntimeError(f"upstream HTTP {resp.status if resp else 'none'} for missing chunk")
                        got = 0
                        want = cend - pos + 1
                        while got < want:
                            block = resp_read(resp, min(STREAM_BLOCK, want - got))
                            if not block:
                                break
                            handler.wfile.write(block)
                            tee(pos + got, block)
                            got += len(block)
                            written += len(block)
                            up_bytes += len(block)
                            now = time.time()
                            if now - last_ts >= 0.25 or written - last_bytes >= 262144:
                                last_ts = now
                                last_bytes = written
                                ent.last_access = now
                                ent.last_stream_ts = now
                                self._stream_update(ent.key, sid, written)
                        if got != want:
                            raise RuntimeError(f"upstream short read {got}/{want}")
                    finally:
                        if conn is not None:
                            try:
                                conn.close()
                            except Exception:
                                pass
                    pos = cend + 1
        finally:
            for fd0 in (fd, sfd):
                if fd0 >= 0:
                    try:
                        os.close(fd0)
                    except OSError:
                        pass
            if sid:
                self._stream_update(ent.key, sid, written)
                self._stream_end(ent.key, sid)
        log.info("SERVE total=%.1fMB range=%d-%d local=%.1fMB upstream=%.1fMB xcache=%s rel=%s",
                 total / 1048576, start, end, local_bytes / 1048576, up_bytes / 1048576,
                 xcache, ent.rel_path)

    # ---- cache management
    def _remove_entry_files(self, ent: CacheEntry):
        """删除缓存视频文件与元数据，并清理缓存目录下因此变空的父目录。"""
        ent.removed = True
        root = self.dir
        for fp in (ent.data_path, ent.meta_path, ent.sidecar_path):
            try:
                os.unlink(fp)
            except OSError:
                pass
        parent = os.path.dirname(ent.data_path)
        root_norm = os.path.normpath(root)
        while parent and os.path.normpath(parent) != root_norm and parent.startswith(root_norm + os.sep):
            try:
                os.rmdir(parent)
            except OSError:
                break
            parent = os.path.dirname(parent)

    def _drop_entry(self, key: str, ent: CacheEntry, reason: str = ""):
        with self.lock:
            if self.cache.get(key) is ent:
                self.cache.pop(key, None)
        ent.stop.set()
        self._remove_entry_files(ent)
        if reason:
            log.info("%s rel=%s", reason, ent.rel_path)

    def _scan_cached_files(self) -> tuple[list[dict], int]:
        """直接扫描缓存目录，返回实际存在的视频文件（大小、总大小、百分比）及总磁盘占用。
        缓存目录内不含任何 JSON 元数据；用户手动删除文件后，列表与占用会立即反映真实状态。
        已缓存大小按已写入字节区间统计（与「正在拉取的任务」同源）：播放器探测时长时
        会请求文件尾部 Range，使稀疏文件逻辑大小撑到整集，直接用 st_size 会误显示 100%。
        """
        total_by_rel: dict[str, int] = {}
        done_by_rel: dict[str, int] = {}
        side_disk_by_rel: dict[str, int] = {}
        with self.lock:
            for e in self.cache.values():
                if e.total > 0:
                    total_by_rel[e.rel_path] = max(total_by_rel.get(e.rel_path, 0), int(e.total))
                    if not e.removed:
                        done_by_rel[e.rel_path] = max(done_by_rel.get(e.rel_path, 0), int(e.bytes_done))
        try:
            names = os.listdir(META_DIR)
        except OSError:
            names = []
        for fn in names:
            if not fn.endswith(".json"):
                continue
            try:
                with open(os.path.join(META_DIR, fn), "r", encoding="utf-8") as f:
                    meta = json.load(f)
                rel = safe_rel_path(meta.get("rel_path") or "")
                tot = int(meta.get("total") or 0)
                if rel and tot > 0:
                    total_by_rel.setdefault(rel, tot)
                    if meta.get("complete"):
                        done = tot
                    else:
                        done = sum(
                            max(0, min(tot, int(end)) - max(0, int(start)))
                            for start, end in (meta.get("written") or [])
                            if isinstance(start, (int, float)) and isinstance(end, (int, float))
                        )
                    done_by_rel[rel] = max(done_by_rel.get(rel, 0), min(tot, done))
                    sk = str(meta.get("key") or "")
                    if sk:
                        try:
                            sst = os.stat(os.path.join(META_DIR, sk + ".idx"))
                            side_disk_by_rel[rel] = int(getattr(sst, "st_blocks", 0)) * 512 or int(sst.st_size)
                        except OSError:
                            pass
            except Exception:  # noqa
                continue
        files: list[dict] = []
        disk_used = 0
        root = self.dir
        for dp, dns, fns in os.walk(root):
            dns[:] = [d for d in dns if d != ".meta"]
            for fn in fns:
                if fn.startswith(".") or fn.endswith(".json"):
                    continue
                fp = os.path.join(dp, fn)
                try:
                    st = os.stat(fp)
                    if not os.path.isfile(fp):
                        continue
                except OSError:
                    continue
                size = int(st.st_size)
                disk = int(getattr(st, "st_blocks", 0)) * 512 or size
                rel = os.path.relpath(fp, root).replace(os.sep, "/")
                disk += side_disk_by_rel.pop(rel, 0)
                disk_used += disk
                tot = total_by_rel.get(rel, 0)
                done = done_by_rel.get(rel)
                # 已缓存大小按元数据写入区间统计（包含暂存在 sidecar 的索引分块），不按主文件逻辑大小
                cached = min(tot, done) if (done is not None and tot > 0) else size
                pct = round(min(100.0, cached * 100 / tot), 1) if tot > 0 else (100.0 if cached > 0 else 0.0)
                files.append({
                    "rel": rel,
                    "name": fn,
                    "display": display_title(rel, self.proxy_state.titles),
                    "size": cached,
                    "total": tot,
                    "pct": pct,
                    "mtime": st.st_mtime,
                    "protected": self._protects(rel),
                })
        # 按文件时间倒序：最近缓存/更新的文件排在最前
        files.sort(key=lambda x: (-x["mtime"], x["rel"]))
        return files, disk_used

    def clear_cache(self) -> dict:
        with self.dir_lock:
            directory = self.dir
            with self.jobs_lock:
                for task in self.manual_tasks:
                    ev = task.get("_stop")
                    if ev is not None:
                        ev.set()
                self.manual_tasks = []
                self._save_jobs_locked()
            with self.lock:
                for e in self.cache.values():
                    e.removed = True
                    e.stop.set()
                self.cache.clear()
                self.backoff.clear()
                self.triggered.clear()
                self.play.clear()
            removed = 0
            if os.path.isdir(directory):
                for dp, dns, fns in os.walk(directory, topdown=False):
                    for fn in fns:
                        try:
                            os.unlink(os.path.join(dp, fn))
                            removed += 1
                        except OSError:
                            pass
                    for dn in dns:
                        try:
                            os.rmdir(os.path.join(dp, dn))
                        except OSError:
                            pass
            # 同步清除应用数据目录中的缓存元数据（保留 manual_jobs.json 的任务记录）
            try:
                for fn in os.listdir(META_DIR):
                    if fn.endswith(".json") or fn.endswith(".tmp") or fn.endswith(".idx"):
                        try:
                            os.unlink(os.path.join(META_DIR, fn))
                        except OSError:
                            pass
            except OSError:
                pass
        log.info("缓存已清空 dir=%s files=%d", directory, removed)
        return {"removed_files": removed, "dir": directory}

    def refresh_index(self) -> dict:
        idx = self.index
        diff = idx.refresh()
        self._apply_strm_diff(diff)
        with idx.lock:
            return {
                "entries": len(idx.url_to_strm),
                "root": idx.root,
                "added": len(diff.get("added") or []),
                "removed": len(diff.get("removed") or []),
            }

    def _strm_refresh_sec(self) -> float:
        """用户设定的 STRM 索引定时刷新间隔（秒）；0 表示仅在启动与手动重建时刷新。"""
        c = (self.hub.cfg or {}).get("cache") or {}
        try:
            minutes = int(c.get("strm_refresh_minutes", 5))
        except (TypeError, ValueError):
            minutes = 5
        return max(0, minutes) * 60.0

    def _maybe_refresh_index(self):
        self._refresh_index_apply()

    def _refresh_index_apply(self):
        """到达刷新间隔时重建 STRM 索引，并按监听设置处理增删变化。"""
        sec = self._strm_refresh_sec()
        if sec <= 0 or time.time() - self.index.last_refresh <= sec:
            return
        self._apply_strm_diff(self.index.refresh())

    def _apply_strm_diff(self, diff: dict):
        """按 STRM 增删监听设置处理索引变化：删除对应缓存、或自动预缓存新增文件。"""
        if not diff or not self.hub.cfg:
            return
        c = self.hub.cfg["cache"]
        removed_urls = set(diff.get("removed_urls") or [])
        added_rels = list(diff.get("added") or [])
        removed_bases = {
            (r[:-5] if r.lower().endswith(".strm") else r)
            for r in (diff.get("removed") or [])
        }
        if c.get("strm_watch_removed") and (removed_urls or removed_bases):
            def _is_stale(ent):
                if ent.path in removed_urls:
                    return True
                rel = ent.rel_path
                if rel.startswith("_Emby/"):
                    tail = rel[6:]
                    return any(tail.startswith(b + ".") for b in removed_bases)
                return False
            with self.dir_lock:
                with self.lock:
                    stale = [ent for ent in self.cache.values() if _is_stale(ent)]
                    for ent in stale:
                        self.cache.pop(ent.key, None)
                        ent.removed = True
                        ent.stop.set()
                for ent in stale:
                    self._remove_entry_files(ent)
            if stale:
                log.info("STRM 删除监听：移除 %d 个对应缓存", len(stale))
            # 同步移出已失效 STRM 的手动预缓存任务
            targets = {str(r.get("target") or "") for r in self.hub.cfg.get("routes", []) if r.get("target")}
            for url in removed_urls:
                for target in targets:
                    self._drop_manual_for_key(cache_key(target, url), "STRM 文件已删除")
        if c.get("strm_watch_added") and added_rels:
            mode = "minutes" if c.get("strm_auto_cache_mode") == "minutes" else "percent"
            value = int(c.get("strm_auto_cache_minutes", 10)) if mode == "minutes" else int(c.get("strm_auto_cache_percent", 50))
            try:
                res = self.start_manual_cache("", mode, value, sources=added_rels, auto_tag="strm_added")
                log.info("STRM 新增监听：自动加入 %d 个预缓存任务（%s %s）",
                         (res.get("count") or len(res.get("tasks") or [])), mode, value)
            except Exception as e:  # noqa
                log.warning("STRM 新增自动预缓存失败: %s", e)

    def _cleanup_loop(self):
        while True:
            time.sleep(3)
            try:
                if self.hub.cfg:
                    self._refresh_index_apply()
                self._cleanup_once()
            except Exception as e:  # noqa
                log.warning("清理任务出错: %s", e)

    def _cleanup_once(self):
        c = self.hub.cfg["cache"]
        now = time.time()
        max_bytes = int(c["max_size_gb"] * 1024 ** 3)
        fires: list[tuple[str, str, str, float, str]] = []
        ended_play_keys: list[str] = []
        with self.dir_lock:
            to_remove: list[tuple[str, CacheEntry, str]] = []
            with self.lock:
                active_keys = {
                    key for key, st in self.play.items()
                    if any(s.get("active") for s in st.get("streams", {}).values())
                }
                # 播放流全部断开且超过宽限期的正在播放状态
                for key, st in list(self.play.items()):
                    if key in active_keys:
                        st["ended_ts"] = 0.0
                        continue
                    ref_ts = st.get("ended_ts") or st.get("last_active_ts") or st.get("last_ts") or 0.0
                    if now - ref_ts > PLAY_STOP_GRACE:
                        self.play.pop(key, None)
                        self.triggered.discard(key)
                        self.reports.pop(key, None)
                # 按实际从 StrmCache 拉取的字节进度检查下一集触发条件
                for key, st in self.play.items():
                    total = float(st.get("total", 0) or 0)
                    if total <= 0:
                        continue
                    if total > 0 and float(st.get("read_end", 0.0) or 0.0) >= total * 0.999:
                        st["read_end"] = total
                        st["pull_done"] = True
                    fuel = self._check_trigger_locked(key, st)
                    if fuel:
                        fires.append(fuel)
                # 用户手动删除缓存视频文件后，移除失效的内存条目与元数据（不自动重下，下次用到时作为新任务）
                for key, ent in list(self.cache.items()):
                    if key in active_keys or ent.readers > 0 or ent.status == "prefetching":
                        continue
                    if not os.path.isfile(ent.data_path):
                        ent.removed = True
                        ent.stop.set()
                        self.cache.pop(key, None)
                        for fp0 in (ent.meta_path, ent.sidecar_path):
                            try:
                                os.unlink(fp0)
                            except OSError:
                                pass
                        log.info("CACHE 缓存文件已被删除，移除旧条目: %s", ent.rel_path)
                # 播放缓存不再自动删除：播放中定期保存元数据，停止播放后转为长期缓存保留，
                # 只有缓存总大小超过上限（LRU 淘汰）或用户手动清空时才删除文件。
                for key, ent in list(self.cache.items()):
                    if ent.kind != "playing":
                        continue
                    if key in active_keys or ent.readers > 0:
                        if now - ent.last_meta_save >= 10.0:
                            ent.last_meta_save = now
                            ent.save_meta(ent.total > 0 and ent.bytes_done >= ent.total)
                        continue
                    ent.stop.set()  # 取消后台整集拉取，已缓存数据保留
                    ent.play_pull_started = False
                    ent.kind = "prefetch"
                    pct = ent.bytes_done * 100 / ent.total if ent.total > 0 else 0
                    if ent.total > 0 and ent.bytes_done >= ent.total:
                        ent.status = "complete"
                        ent.save_meta(True)
                    else:
                        # 正在播放项目不进入预缓存列表；播放结束后仅保留为普通缓存（不计入列表）
                        ent.status = "ready"
                        ent.save_meta(False)
                    log.info("PLAY 停止播放，已缓存 %.1f%% 保留: %s", pct, ent.rel_path)
                    ended_play_keys.append(key)
                # 仅当缓存总大小超过上限时按 LRU 淘汰最早访问的条目
                remaining = list(self.cache.items())
                total_size = sum(entry_disk_bytes(e) for _k, e in remaining)
                if total_size > max_bytes:
                    candidates = sorted(
                        (
                            (e.last_access, k, e) for k, e in remaining
                            if e.status != "prefetching"
                            and not (e.kind == "playing" and (e.readers > 0 or k in active_keys))
                            and not self._protects(e.rel_path)
                        ),
                        key=lambda t: t[0],
                    )
                    for _la, k, e in candidates:
                        if total_size <= max_bytes:
                            break
                        disk = entry_disk_bytes(e)
                        self.cache.pop(k, None)
                        e.removed = True
                        e.stop.set()
                        to_remove.append((k, e, "CACHE 超出容量，淘汰最早访问条目"))
                        total_size -= disk
                for k in list(self.backoff.keys()):
                    if self.backoff[k] + 3600 < now:
                        self.backoff.pop(k, None)
            for _key, ent, reason in to_remove:
                ent.stop.set()
                self._remove_entry_files(ent)
                log.info("%s rel=%s", reason, ent.rel_path)
        for key, target, path, ratio, client in fires:
            self._trigger_next(key, target, path, ratio, client)
        for key in ended_play_keys:
            self._resume_manual_after_play(key)

    def status_snapshot(self) -> dict:
        c = self.hub.cfg["cache"]
        to_probe = []
        cached_files, used = self._scan_cached_files()
        with self.lock:
            tasks = []
            active = 0
            playing_count = 0
            active_keys = {
                key for key, st in self.play.items()
                if any(s.get("active") for s in st.get("streams", {}).values())
            }
            for key, e in self.cache.items():
                # 手动预缓存任务在独立的「手动预缓存」列表显示
                if e.manual:
                    continue
                dur = self.durations.get(key, 0.0)
                st = self.play.get(key)
                is_play = e.kind == "playing" or e.trigger_reason == "正在播放"
                pulled = float(st.get("read_end", 0.0) or 0.0) if st else 0.0
                pull_done = bool(st.get("pull_done")) if st else False
                if e.total > 0 and pulled >= e.total * 0.999:
                    pull_done = True
                # 拉取进度到 100%（整集已拉取完成）就移出「正在拉取的任务」
                if e.total > 0 and (pull_done or e.bytes_done >= e.total * 0.999):
                    continue
                # 播放拉取：仅本次有活跃播放会话且未拉满时显示
                if is_play and st is None:
                    continue
                goal_bytes = 0
                if is_play:
                    if key not in active_keys:
                        # 播放会话已暂停/结束：取消后台拉取并移出任务列表，已缓存数据保留
                        e.stop.set()
                        e.play_pull_started = False
                        continue
                    status = "active"
                    playing_count += 1
                    # 与「已缓存文件」统一按实际缓存字节计算进度
                    progress = e.bytes_done * 100 / e.total if e.total > 0 else 0.0
                    source = "播放拉取"
                    client = st.get("client", "-") if st else "-"
                    player = (st.get("player", "") or "") if st else ""
                else:
                    # 下一集预取：仅在拉取中显示；达到预取时长阈值（或整集完成）后立即移出列表，
                    # 缓存文件保留，开始播放时由播放流程接管并继续拉满整集
                    if e.status != "prefetching":
                        continue
                    status = "active"
                    active += 1
                    goal_bytes = int(self._prefetch_goal_bytes(key, e.total, e))
                    progress = e.bytes_done * 100 / e.total if e.total > 0 else 0.0
                    source = "预加载下一集"
                    client = ""
                    player = ""
                if dur <= 0 and e.total > 0:
                    to_probe.append((key, e.target, e.path, e.total))
                tasks.append({
                    "key": key,
                    "name": e.rel_path[:120],
                    "display": display_title(e.rel_path, self.proxy_state.titles),
                    "rel_path": e.rel_path,
                    "status": status,  # active
                    "kind": "playing" if is_play else "prefetch",
                    "source": source,
                    "client": client,
                    "player": player,
                    "pct": round(max(0.0, min(100.0, progress)), 1),
                    "cached_bytes": int(e.bytes_done),
                    "speed_bps": round(e.current_speed(), 1),
                    "total_bytes": int(e.total),
                    "goal_bytes": int(goal_bytes),
                    "pulled_bytes": int(min(pulled, e.total)) if e.total > 0 else 0,
                    "duration": round(dur, 1),
                    "reason": e.trigger_reason,
                    "failed_reason": e.failed_reason,
                    "readers": e.readers,
                    "last_access": e.last_access,
                })
            tasks.sort(key=lambda x: -x["last_access"])
            task_rels = {t["rel_path"] for t in tasks}
            ent_stats = {
                k: (int(e.bytes_done), int(e.total), e.status,
                    round(e.current_speed(), 1), int(e.goal_bytes), e.rel_path,
                    os.path.isfile(e.data_path))
                for k, e in self.cache.items()
            }
        # 手动预缓存任务快照（按添加任务分组，组内按文件显示）
        with self.jobs_lock:
            if self._prune_done_batches_locked():
                self._save_jobs_locked()
            tasks_raw = [self._task_public(t) for t in self.manual_tasks]
        manual_tasks = []
        manual_active_rels = set()
        # 正在拉取的未缓存完文件只显示在「正在拉取的任务」，不重复出现在「已缓存文件」
        cached_files = [f for f in cached_files if f["rel"] not in task_rels]
        for t in tasks_raw:
            key = t.get("key") or ""
            info = ent_stats.get(key)
            ent_bytes = int(info[0]) if info else 0
            ent_total = int(info[1]) if info else 0
            ent_speed = float(info[3]) if info else 0.0
            ent_goal = int(info[4]) if info else 0
            ent_rel = info[5] if info else ""
            st = str(t.get("status") or "queued")
            goal = int(t.get("goal") or 0) or ent_goal
            total_b = int(t.get("total") or 0) or ent_total
            # 缓存条目与磁盘文件是否存在（不能用 .strm 相对路径比对真实视频文件名）
            missing_file = not (info and info[6])
            if st in ("queued", "running", "paused") and ent_rel:
                manual_active_rels.add(ent_rel)
            if missing_file:
                ent_bytes = 0
            if ent_bytes > 0:
                cached = min(ent_bytes, goal) if goal > 0 else ent_bytes
            else:
                cached = int(t.get("cached") or 0)
                if goal > 0:
                    cached = min(cached, goal)
            if missing_file:
                cached = 0
            err = t.get("error", "")
            if missing_file and st == "done" and not err:
                err = "缓存文件已被删除，重新缓存将作为新任务"
            if st == "done":
                pct = 0.0 if missing_file else 100.0
            elif st == "queued":
                pct = 0.0
            else:
                denom = goal or total_b
                pct = round(cached * 100 / denom, 1) if denom > 0 else 0.0
            pct = max(0.0, min(100.0, pct))
            manual_tasks.append({
                "id": t.get("id"),
                "batch": self._batch_of(t),
                "rel": t.get("rel", ""),
                "name": t.get("name") or os.path.basename(str(t.get("rel") or "")),
                "display": display_title(t.get("rel") or ent_rel or t.get("name") or "", self.proxy_state.titles),
                "source": t.get("source", ""),
                "source_kind": t.get("source_kind", ""),
                "source_label": t.get("source_label", ""),
                "mode": t.get("mode", "full"),
                "value": int(t.get("value") or 0),
                "status": st,
                "pause_reason": str(t.get("pause_reason") or ""),
                "error": err,
                "total_bytes": int(total_b),
                "goal_bytes": int(goal),
                "cached_bytes": int(cached),
                "pct": pct,
                "speed_bps": int(ent_speed) if st in ("running", "queued") and not missing_file else 0,
                "created": t.get("created", 0),
                "updated": t.get("updated", 0),
            })
        # 按创建顺序稳定排序（新批次在前），暂停/继续只改状态不改顺序
        manual_tasks.sort(key=lambda x: (0 if x["status"] in ("running", "queued", "paused") else 1, -x["created"]))
        # 按「添加任务」分组：每组汇总总进度与总速度，组内保留每个 STRM 文件的进度与速度
        group_map: dict[str, dict] = {}
        for item in manual_tasks:
            bid = item.get("batch") or ("legacy-" + str(item.get("id") or "").split("-", 1)[0])
            item["batch"] = bid
            grp = group_map.get(bid)
            if grp is None:
                grp = {
                    "id": bid,
                    "source": item.get("source", ""),
                    "source_kind": item.get("source_kind", ""),
                    "source_label": item.get("source_label", ""),
                    "mode": item.get("mode", "full"),
                    "value": int(item.get("value") or 0),
                    "created": item.get("created", 0),
                    "updated": item.get("updated", 0),
                    "items": [],
                }
                group_map[bid] = grp
            grp["items"].append(item)
            if float(item.get("updated") or 0) > float(grp["updated"] or 0):
                grp["updated"] = item.get("updated", 0)
        manual_groups = []
        for grp in group_map.values():
            items = grp["items"]
            items.sort(key=lambda x: (0 if x["status"] in ("running", "queued", "paused") else 1,
                                      natkey(x.get("rel") or x.get("name") or "")))
            sts = [x["status"] for x in items]
            if all(st == "done" for st in sts):
                continue  # 已完成的分组自动移出列表
            if any(st == "running" for st in sts):
                gst = "running"
            elif any(st == "queued" for st in sts):
                gst = "queued"
            elif any(st == "paused" for st in sts):
                gst = "paused"
            elif any(st == "failed" for st in sts):
                gst = "failed"
            else:
                gst = "cancelled"
            cached_b = sum(int(x.get("cached_bytes") or 0) for x in items)
            target_b = sum(int(x.get("goal_bytes") or x.get("total_bytes") or 0) for x in items)
            total_b = sum(int(x.get("total_bytes") or 0) for x in items)
            unknown = sum(1 for x in items
                          if not (int(x.get("goal_bytes") or 0) or int(x.get("total_bytes") or 0)))
            speed = sum(float(x.get("speed_bps") or 0) for x in items)
            if gst == "done":
                gpct = 100.0
            elif target_b > 0:
                gpct = cached_b * 100.0 / target_b
            else:
                gpct = 0.0
            if gst in ("running", "queued", "paused") and gpct > 99.9:
                gpct = 99.9
            paused_items = [x for x in items if x.get("status") == "paused"]
            g_pause_reason = (
                "playing"
                if paused_items and all(x.get("pause_reason") == "playing" for x in paused_items)
                else ""
            )
            manual_groups.append({
                "id": grp["id"],
                "source": grp["source"],
                "source_kind": grp.get("source_kind", ""),
                "source_label": grp.get("source_label", ""),
                "mode": grp["mode"],
                "value": int(grp["value"] or 0),
                "status": gst,
                "pause_reason": g_pause_reason,
                "count": len(items),
                "done_count": sum(1 for st in sts if st == "done"),
                "failed_count": sum(1 for st in sts if st == "failed"),
                "cancelled_count": sum(1 for st in sts if st == "cancelled"),
                "running_count": sum(1 for st in sts if st == "running"),
                "queued_count": sum(1 for st in sts if st == "queued"),
                "paused_count": sum(1 for st in sts if st == "paused"),
                "unknown_count": unknown,
                "cached_bytes": cached_b,
                "goal_bytes": target_b,
                "target_bytes": target_b,
                "total_bytes": total_b,
                "pct": round(max(0.0, min(100.0, gpct)), 1),
                "speed_bps": round(speed, 1),
                "created": grp["created"],
                "updated": grp["updated"],
                "items": items,
            })
        group_order = {"running": 0, "queued": 1, "paused": 2, "failed": 3, "cancelled": 4}
        manual_groups.sort(key=lambda x: (group_order.get(x["status"], 5), -float(x["created"] or 0)))
        # 正在手动缓存 / 暂停待续的文件同样不重复出现在「已缓存文件」
        cached_files = [f for f in cached_files if f["rel"] not in manual_active_rels]
        # 文件夹视角汇总：各级目录的已缓存大小、视频总大小、文件数及保护状态
        folders: dict[str, dict] = {}
        for f in cached_files:
            parts = f["rel"].split("/")[:-1]
            for i in range(1, len(parts) + 1):
                fp = "/".join(parts[:i])
                item = folders.get(fp)
                if item is None:
                    item = {
                        "path": fp,
                        "name": parts[i - 1],
                        "parent": "/".join(parts[:i - 1]),
                        "size": 0,
                        "total": 0,
                        "files": 0,
                        "protected": self._protects(fp),
                        "direct": fp in self.protected_paths,
                    }
                    folders[fp] = item
                item["size"] += f["size"]
                item["total"] += f["total"]
                item["files"] += 1
        cached_folders = sorted(folders.values(), key=lambda x: (x["parent"], x["name"]))
        for key, target, path, total in to_probe[:8]:
            self.ensure_duration(target, path, total, key)
        directory = self.dir
        disk_free = disk_total = None
        try:
            du = shutil.disk_usage(directory)
            disk_free, disk_total = du.free, du.total
        except OSError:
            pass
        idx = self.index
        with idx.lock:
            strm_entries = len(idx.url_to_strm)
            strm_refreshed = idx.last_refresh
        return {
            "dir": directory,
            "enabled": c["enabled"],
            "prefetch_next": c["prefetch_next"],
            "used_bytes": used,
            "max_bytes": int(c["max_size_gb"] * 1024 ** 3),
            "disk_free": disk_free,
            "disk_total": disk_total,
            "active_prefetch": active,
            "active_playing": playing_count,
            "tasks": tasks,
            "entry_count": len(cached_files),
            "cached_files": cached_files,
            "cached_folders": cached_folders,
            "protected_paths": sorted(self.protected_paths),
            "manual_tasks": manual_tasks,
            "manual_groups": manual_groups,
            "strm_entries": strm_entries,
            "strm_last_refresh": strm_refreshed,
            "strm_exists": os.path.isdir(c["strm_root"]),
        }


# --------------------------------------------------------------------------- HTTP helpers
def rewrite_html(raw: bytes, prefix: str) -> bytes:
    try:
        s = raw.decode("utf-8")
    except UnicodeDecodeError:
        s = raw.decode("utf-8", "replace")

    def repl(m):
        attr, quote, url = m.group(1), m.group(2), m.group(3)
        if url == prefix or url.startswith(prefix + "/"):
            return m.group(0)
        return f"{attr}={quote}{prefix}{url}{quote}"

    s = re.sub(r"(?i)\b(href|src|action)=([\"'])(/[^\"']*)\2", repl, s)
    return s.encode("utf-8")


def stream_http(handler, route: dict, upstream_path: str, prefix: str):
    """Generic reverse proxy for one request (streaming, Range/redirect/WebSocket)."""
    target = route["target"]
    if (handler.headers.get("Upgrade") or "").lower() == "websocket":
        return proxy_websocket(handler, target, upstream_path)
    rewrite = prefix not in ("", "/")
    scheme, host, port = parse_target(target)
    conn = _connect(scheme, host, port, PROXY_TIMEOUT)
    try:
        conn.putrequest(handler.command, upstream_path, skip_host=True, skip_accept_encoding=True)
        conn.putheader("Host", _host_header(scheme, host, port))
        for k, v in handler.headers.items():
            lk = k.lower()
            if lk in REQ_SKIP:
                continue
            if rewrite and lk == "accept-encoding":
                continue
            conn.putheader(k, v)
        if rewrite:
            conn.putheader("Accept-Encoding", "identity")
        cl = handler.headers.get("Content-Length")
        pre_body = getattr(handler, "_pre_body", None)
        handler._pre_body = None
        body_len = len(pre_body) if pre_body is not None else (int(cl) if (cl and cl.isdigit()) else 0)
        has_body = body_len > 0 or handler.command in ("POST", "PUT", "PATCH")
        if has_body:
            conn.putheader("Content-Length", str(body_len))
        conn.endheaders()
        if pre_body is not None:
            if pre_body:
                conn.send(pre_body)
        else:
            rem = body_len
            while rem > 0:
                chunk = handler.rfile.read(min(65536, rem))
                if not chunk:
                    break
                conn.send(chunk)
                rem -= len(chunk)
        resp = conn.getresponse()
        status = resp.status
        ctype = (resp.getheader("Content-Type") or "").lower()
        rewrite_html_body = rewrite and "text/html" in ctype and handler.command != "HEAD"

        out_headers = []
        for k, v in resp.getheaders():
            lk = k.lower()
            if lk in RESP_SKIP:
                continue
            if rewrite and lk == "location" and v.startswith("/") and not v.startswith("//"):
                if not (v == prefix or v.startswith(prefix + "/")):
                    v = prefix + v
            out_headers.append((k, v))
        content_length = resp.getheader("Content-Length")

        if rewrite_html_body:
            body = resp.read(8 * 1024 * 1024 + 1)
            if len(body) > 8 * 1024 * 1024:
                raise RuntimeError("HTML 响应过大")
            body = rewrite_html(body, prefix)
            handler.send_response(status)
            for k, v in out_headers:
                handler.send_header(k, v)
            handler.send_header("Content-Length", str(len(body)))
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler._headers_sent = True
            handler.wfile.write(body)
            return

        handler.send_response(status)
        for k, v in out_headers:
            handler.send_header(k, v)
        if content_length is not None:
            handler.send_header("Content-Length", content_length)
        handler.send_header("Connection", "close")
        handler.end_headers()
        handler._headers_sent = True
        if handler.command == "HEAD":
            return
        while True:
            block = resp.read(65536)
            if not block:
                break
            handler.wfile.write(block)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def proxy_websocket(handler, target: str, upstream_path: str):
    scheme, host, port = parse_target(target)
    try:
        up = socket.create_connection((host, port), timeout=15)
    except OSError as e:
        if not handler._headers_sent:
            handler._send_json(502, {"error": f"上游不可达: {e}", "target": target})
        return
    try:
        if scheme == "https":
            up = ssl._create_unverified_context().wrap_socket(up, server_hostname=host)
        lines = [f"{handler.command} {upstream_path} HTTP/1.1"]
        for k, v in handler.headers.items():
            if k.lower() == "host":
                continue
            lines.append(f"{k}: {v}")
        lines.append(f"Host: {_host_header(scheme, host, port)}")
        up.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1", "replace"))
        client_sock = handler.connection
        client_sock.setblocking(False)
        up.setblocking(False)
        handler.close_connection = True
        last = time.time()
        while True:
            now = time.time()
            if now - last > 300:
                break
            try:
                r, _, _ = select.select([client_sock, up], [], [], 1.0)
            except (OSError, ValueError):
                break
            if not r:
                continue
            for s in r:
                try:
                    data = s.recv(65536)
                except (BlockingIOError, InterruptedError):
                    continue
                except OSError:
                    return
                if not data:
                    return
                last = time.time()
                other = up if s is client_sock else client_sock
                try:
                    other.setblocking(True)
                    other.sendall(data)
                    other.setblocking(False)
                except OSError:
                    return
    finally:
        try:
            up.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- servers
class GatewayServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, hub: "Hub"):
        self.hub = hub
        super().__init__(addr, handler)


class AdminServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, hub: "Hub"):
        self.hub = hub
        super().__init__(addr, handler)


class GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"StrmCache/{APP_VERSION}"
    disable_nagle_algorithm = True
    _headers_sent = False

    def log_message(self, fmt, *args):
        return

    def _send_json(self, code: int, obj):
        if self._headers_sent:
            return
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.close_connection = True
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self._headers_sent = True
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except Exception:
                pass

    def _redirect(self, location: str):
        self.close_connection = True
        self.send_response(301)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self.end_headers()
        self._headers_sent = True

    def _dispatch(self):
        self._headers_sent = False
        self._pre_body = None
        self.close_connection = True
        hub: Hub = self.server.hub
        port = self.server.server_port
        routes = hub.port_routes.get(port) or []
        raw = self.path
        if not raw.startswith("/"):
            raw = "/" + raw
        path, sep, query = raw.partition("?")
        qs = (sep + query) if sep else ""
        route = None
        rest = None
        for r in routes:
            pfx = r["prefix"]
            if pfx == "/":
                route = r
                rest = path + qs
                break
            if path == pfx:
                self._redirect(pfx + "/" + qs)
                return
            if path.startswith(pfx + "/"):
                route = r
                rest = path[len(pfx):] + qs
                break
        if route is None:
            self._send_json(404, {"error": "no route", "port": port, "hint": "该端口上没有匹配的路由或媒体库反代，请在管理界面检查"})
            return

        cache = hub.cfg["cache"]
        rest_path = rest.split("?", 1)[0]
        module = route.get("module", "route")

        if module == "proxy":
            # ---- 媒体库反向代理模块（Emby / Jellyfin / 飞牛影视）
            if route.get("cache_play") and (
                rest_path.startswith("/emby/")
                or rest_path.startswith("/Videos/")
                or media_proxy.stream_item(rest_path) is not None
                or self.headers.get("X-Emby-Authorization")
                or self.headers.get("X-Emby-Token")
            ):
                hub.engine.remember_proxy_auth(route["target"], self)
            # 客户端上报的真实播放进度：先记录下来，再原样转发给上游
            if route.get("cache_play") and self.command in ("POST", "PUT") and media_proxy.is_progress_path(rest_path):
                try:
                    cl = self.headers.get("Content-Length")
                    n = int(cl) if (cl and cl.isdigit()) else 0
                    body = self.rfile.read(min(n, 1024 * 1024)) if n > 0 else b""
                    self._pre_body = body
                    hub.engine.proxy_progress(route["target"], rest_path, body, route)
                except Exception as e:  # noqa
                    log.debug("记录媒体库进度上报失败: %s", e)
            # 媒体库播放流：解析为底层 STRM 地址后进入播放缓存与下一集预取
            if (route.get("cache_play") and cache["enabled"]
                    and self.command in ("GET", "HEAD")
                    and media_proxy.stream_item(rest_path) is not None):
                hub.engine.serve_proxy_play(self, route, rest, self.command == "HEAD")
                return
        else:
            # ---- STRM 路由转发模块：仅播放路径前缀下的请求进入播放缓存
            if (route.get("cache_play") and cache["enabled"]
                    and self.command in ("GET", "HEAD")
                    and rest_path.startswith(cache["play_prefix"])):
                hub.engine.serve_play(self, route, rest, self.command == "HEAD")
                return
        try:
            stream_http(self, route, rest, route["prefix"])
        except (BrokenPipeError, ConnectionResetError) as e:
            log.debug("转发中断 port=%s path=%s: %s", port, path[:60], e)
        except Exception as e:  # noqa
            log.warning("转发失败 port=%s prefix=%s target=%s: %s", port, route["prefix"], route["target"], e)
            try:
                self._send_json(502, {"error": f"上游不可达: {e}", "target": route["target"]})
            except Exception:
                pass


for _m in ("GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"):
    setattr(GatewayHandler, "do_" + _m, GatewayHandler._dispatch)


class AdminHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"StrmCache-Admin/{APP_VERSION}"

    def log_message(self, fmt, *args):
        return

    # ---- helpers
    def _send(self, code: int, data: bytes, ctype: str, extra: dict | None = None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(data)
            except Exception:
                pass

    def _json(self, code: int, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _body(self, limit: int = 2 * 1024 * 1024) -> bytes:
        cl = self.headers.get("Content-Length")
        n = int(cl) if (cl and cl.isdigit()) else 0
        if n > limit:
            raise ValueError("请求体过大")
        return self.rfile.read(n) if n > 0 else b""

    # ---- GET
    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlsplit(self.path).path
        hub: Hub = self.server.hub
        hit = WEB_FILES.get(path)
        if hit:
            fn, ctype = hit
            try:
                with open(os.path.join(WEB_DIR, fn), "rb") as f:
                    data = f.read()
            except OSError:
                msg = f"管理界面文件缺失: web/{fn}".encode("utf-8")
                self._send(200, msg, "text/plain; charset=utf-8")
                return
            self._send(200, data, ctype)
            return
        if path == "/favicon.ico":
            self._send(204, b"", "image/x-icon")
            return
        if path == "/api/config":
            self._json(200, {
                "config": public_config(hub.cfg),
                "admin_port": ADMIN_PORT,
                "version": APP_VERSION,
                "allowed_cache_roots": ALLOWED_CACHE_ROOTS,
            })
            return
        if path == "/api/overview":
            self._json(200, hub.overview())
            return
        if path == "/api/browse":
            qs = parse_qs(urlsplit(self.path).query)
            raw_path = (qs.get("path") or [""])[0]
            self._json(200, browse_dirs(raw_path, hub.cfg["cache"]["strm_root"]))
            return
        if path == "/api/strm/browse":
            qs = parse_qs(urlsplit(self.path).query)
            raw_path = (qs.get("path") or [""])[0]
            preview = str((qs.get("preview") or [""])[0]).lower() in ("1", "true", "yes")
            self._json(200, hub.engine.browse_strm(raw_path, preview=preview))
            return
        self._json(404, {"error": "not found"})

    # ---- PUT
    def do_PUT(self):
        path = urlsplit(self.path).path
        if path != "/api/config":
            self._json(404, {"error": "not found"})
            return
        try:
            raw = json.loads(self._body().decode("utf-8"))
        except Exception:
            self._json(400, {"error": "请求体不是合法 JSON"})
            return
        if isinstance(raw, dict) and "config" in raw:
            raw = raw["config"]
        try:
            new_cfg = self.server.hub.update_config(raw)
        except ConfigError as e:
            self._json(400, {"error": str(e)})
            return
        except OSError as e:
            self._json(500, {"error": f"写入配置失败: {e}"})
            return
        self._json(200, {"ok": True, "config": public_config(new_cfg)})

    # ---- POST
    def do_POST(self):
        path = urlsplit(self.path).path
        if path != "/api/action":
            self._json(404, {"error": "not found"})
            return
        try:
            body = json.loads(self._body().decode("utf-8"))
        except Exception:
            self._json(400, {"error": "请求体不是合法 JSON"})
            return
        action = str((body or {}).get("action") or "")
        hub: Hub = self.server.hub
        try:
            if action == "clear_cache":
                res = hub.engine.clear_cache()
            elif action == "refresh_index":
                res = hub.engine.refresh_index()
            elif action == "test_target":
                res = hub.test_target(str((body or {}).get("target") or ""))
            elif action == "manual_cache":
                res = hub.engine.start_manual_cache(
                    str((body or {}).get("source") or ""),
                    str((body or {}).get("mode") or ""),
                    (body or {}).get("value", 0),
                    (body or {}).get("sources"),
                )
            elif action == "manual_cancel":
                res = hub.engine.cancel_manual_job(str((body or {}).get("id") or ""))
            elif action == "manual_pause":
                res = hub.engine.pause_manual_job(str((body or {}).get("id") or ""))
            elif action == "manual_resume":
                res = hub.engine.resume_manual_job(str((body or {}).get("id") or ""))
            elif action == "manual_retry":
                res = hub.engine.retry_manual_job(str((body or {}).get("id") or ""))
            elif action == "manual_delete":
                res = hub.engine.delete_manual_job(str((body or {}).get("id") or ""))
            elif action == "manual_batch_pause":
                res = hub.engine.pause_manual_batch(str((body or {}).get("batch") or ""))
            elif action == "manual_batch_resume":
                res = hub.engine.resume_manual_batch(str((body or {}).get("batch") or ""))
            elif action == "manual_batch_retry":
                res = hub.engine.retry_manual_batch(str((body or {}).get("batch") or ""))
            elif action == "manual_batch_cancel":
                res = hub.engine.cancel_manual_batch(str((body or {}).get("batch") or ""))
            elif action == "manual_batch_delete":
                res = hub.engine.delete_manual_batch(str((body or {}).get("batch") or ""))
            elif action == "cache_protect":
                res = hub.engine.set_protected(
                    (body or {}).get("path") or "",
                    bool((body or {}).get("protected", True)),
                )
            else:
                self._json(400, {"error": f"未知操作: {action}"})
                return
        except ConfigError as e:
            self._json(400, {"error": str(e)})
            return
        self._json(200, {"ok": True, "result": res})


# --------------------------------------------------------------------------- hub
class Hub:
    def __init__(self, ring: LogRing):
        self.lock = threading.RLock()
        self.routes_lock = threading.RLock()
        self.log_ring = ring
        self.cfg: dict = {}
        self.port_routes: dict[int, list[dict]] = {}
        self.listeners: dict[int, dict] = {}
        self.admin_server: AdminServer | None = None
        self.engine: Engine | None = None

    # ---- config persistence
    def _load_config(self) -> dict:
        if os.path.exists(CONFIG_PATH):
            legacy = False
            try:
                with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                legacy = isinstance(raw, dict) and "proxies" not in raw
                cfg = normalize_config(raw, None)
                if legacy:
                    # 旧配置结构（只有 routes）补全为 routes + proxies 并写回
                    self._write_config(cfg)
                    if cfg.get("proxies"):
                        log.info("已将旧配置中的 %d 个媒体库反向代理拆分到 proxies", len(cfg["proxies"]))
                return cfg
            except Exception as e:  # noqa
                bad = f"{CONFIG_PATH}.bad-{int(time.time())}"
                try:
                    os.replace(CONFIG_PATH, bad)
                except OSError:
                    bad = "(重命名失败)"
                log.warning("配置文件无效 (%s)，已备份到 %s，使用默认配置", e, bad)
        cfg = normalize_config(default_config(), None)
        self._write_config(cfg)
        return cfg

    def _write_config(self, cfg: dict):
        d = os.path.dirname(CONFIG_PATH) or "."
        os.makedirs(d, exist_ok=True)
        tmp = CONFIG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(storage_config(cfg), f, ensure_ascii=False, indent=2)
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, CONFIG_PATH)

    def _port_available(self, port: int) -> bool:
        info = self.listeners.get(port)
        if info and info.get("server") is not None:
            return True  # 已被本进程当前路由监听，沿用即可
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("0.0.0.0", port))
            return True
        except OSError:
            return False
        finally:
            s.close()

    def update_config(self, raw) -> dict:
        with self.lock:
            new = normalize_config(raw, self.cfg)
            for r in new["routes"] + new["proxies"]:
                if not self._port_available(r["listen"]):
                    raise ConfigError(f"监听端口 {r['listen']} 已被占用，请更换端口")
            self._write_config(new)
            old = self.cfg
            self.cfg = new
        log.info("配置已更新: %d 条路由, %d 个媒体库反代, 缓存=%s 目录=%s",
                 len(new["routes"]), len(new["proxies"]), new["cache"]["enabled"], new["cache"]["dir"])
        self._apply_listeners(new)
        self.engine.reconfigure(old, new)
        return new

    # ---- listeners
    def start(self):
        self.cfg = self._load_config()
        self.engine = Engine(self)
        self.engine.start()
        self._apply_listeners(self.cfg)
        try:
            self.admin_server = AdminServer(("0.0.0.0", ADMIN_PORT), AdminHandler, self)
            threading.Thread(
                target=self.admin_server.serve_forever, kwargs={"poll_interval": 0.2}, name="admin", daemon=True
            ).start()
            log.info("管理界面已启动: http://0.0.0.0:%d", ADMIN_PORT)
        except OSError as e:
            log.error("管理端口 %d 监听失败: %s", ADMIN_PORT, e)

    def _apply_listeners(self, cfg: dict):
        desired: dict[int, list[dict]] = {}
        for r in cfg["routes"]:
            if r["enabled"]:
                desired.setdefault(r["listen"], []).append(dict(r, module="route"))
        for p in cfg["proxies"]:
            if p["enabled"]:
                desired.setdefault(p["listen"], []).append(dict(p, module="proxy"))
        for port in desired:
            desired[port].sort(key=lambda r: len(r["prefix"]), reverse=True)
        with self.routes_lock:
            self.port_routes = desired
            remove = [p for p in self.listeners if p not in desired]
            add = [p for p in desired if p not in self.listeners]
            for p in remove:
                info = self.listeners.pop(p)
                self._close_listener(p, info)
                log.info("监听已停止 port=%d", p)
        for p in add:
            self._start_listener(p)

    def _start_listener(self, port: int):
        try:
            srv = GatewayServer(("0.0.0.0", port), GatewayHandler, self)
        except OSError as e:
            self.listeners[port] = {"server": None, "thread": None, "error": str(e)}
            log.error("监听端口 %d 启动失败: %s", port, e)
            return
        t = threading.Thread(
            target=srv.serve_forever, kwargs={"poll_interval": 0.2}, name=f"gw-{port}", daemon=True
        )
        t.start()
        self.listeners[port] = {"server": srv, "thread": t, "error": ""}
        names = [
            ("反代:" if r.get("module") == "proxy" else "路由:") + r["name"]
            for r in self.port_routes.get(port, [])
        ]
        log.info("监听已启动 port=%d entries=%s", port, names)

    def _close_listener(self, port: int, info: dict):
        srv = info.get("server")
        t = info.get("thread")
        if srv is not None:
            try:
                srv.shutdown()
                srv.server_close()
            except Exception as e:  # noqa
                log.warning("关闭监听 port=%d 出错: %s", port, e)
        if t is not None and t is not threading.current_thread():
            t.join(timeout=2)

    # ---- operations
    def test_target(self, target: str) -> dict:
        target = normalize_target(target)
        scheme, host, port = parse_target(target)
        t0 = time.time()
        conn = None
        try:
            conn = _connect(scheme, host, port, 6.0)
            conn.request("GET", "/", headers={"Host": _host_header(scheme, host, port), "User-Agent": UA_DEFAULT})
            resp = conn.getresponse()
            try:
                resp.read(2048)
            except Exception:
                pass
            return {"ok": True, "status": resp.status, "ms": round((time.time() - t0) * 1000, 1), "target": target}
        except Exception as e:  # noqa
            return {"ok": False, "error": str(e), "ms": round((time.time() - t0) * 1000, 1), "target": target}
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def overview(self) -> dict:
        cfg = self.cfg

        def entry_brief(r: dict, module: str | None = None) -> dict:
            mod = module or r.get("module", "route")
            return {"name": r["name"], "prefix": r["prefix"], "target": r["target"], "module": mod}

        with self.routes_lock:
            port_routes = dict(self.port_routes)
            listeners = []
            for p in sorted(self.listeners.keys()):
                info = self.listeners[p]
                listeners.append({
                    "port": p,
                    "ok": info.get("error") == "",
                    "error": info.get("error", ""),
                    "routes": [entry_brief(r) for r in port_routes.get(p, [])],
                })
        managed = {l["port"] for l in listeners}
        for key, module in (("routes", "route"), ("proxies", "proxy")):
            for r in cfg.get(key, []):
                if r["enabled"] and r["listen"] not in managed:
                    listeners.append({"port": r["listen"], "ok": False, "error": "未监听",
                                      "routes": [entry_brief(r, module)]})
                    managed.add(r["listen"])
        listeners.sort(key=lambda x: x["port"])
        return {
            "version": APP_VERSION,
            "admin_port": ADMIN_PORT,
            "hostname": socket.gethostname(),
            "local_ips": get_local_ips(),
            "now": time.time(),
            "listeners": listeners,
            "cache": self.engine.status_snapshot(),
            "logs": self.log_ring.tail(80),
        }


# --------------------------------------------------------------------------- main
def start_app() -> Hub:
    """启动配置、缓存引擎、监听与网页管理服务，返回 Hub（不阻塞）。"""
    ring = setup_logging()
    hub = Hub(ring)
    hub.start()
    return hub


def shutdown_app(hub: Hub):
    """退出前保存缓存元数据、手动任务进度并关闭监听。"""
    try:
        hub.engine.prepare_shutdown()
    except Exception as e:  # noqa
        log.warning("退出前保存状态失败: %s", e)
    if hub.admin_server is not None:
        threading.Thread(target=hub.admin_server.shutdown, daemon=True).start()
    for p in list(hub.listeners.keys()):
        info = hub.listeners.get(p) or {}
        srv = info.get("server")
        if srv is not None:
            threading.Thread(target=srv.shutdown, daemon=True).start()
    time.sleep(0.3)


def main():
    hub = start_app()

    stop = threading.Event()

    def _shutdown(signum, frame):
        if stop.is_set():
            return
        stop.set()
        log.info("收到信号 %s，正在退出", signum)
        shutdown_app(hub)
        os._exit(0)

    for sig_name in ("SIGTERM", "SIGINT", "SIGBREAK"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _shutdown)
            except (ValueError, OSError):
                pass
    while not stop.is_set():
        time.sleep(1)


if __name__ == "__main__":
    main()
