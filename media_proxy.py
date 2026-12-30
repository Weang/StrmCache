"""媒体库反向代理协议模块（Emby / Jellyfin / 飞牛影视）。

与 STRM 路由转发模块相互独立：本模块只负责媒体库协议适配——
  * 识别播放流路径（如 /emby/Videos/{id}/stream），并归一化为稳定的缓存路径；
  * 识别客户端播放进度上报路径（Sessions/Playing/Progress/Stopped），解析 PositionTicks；
  * 保存客户端认证头（X-Emby-Authorization / X-Emby-Token / UserId）与 itemId 解析缓存；
  * 推断媒体库类型（emby / jellyfin / fnos），以及识别旧版本里混在路由中的媒体库配置。

把媒体库播放流复用为 STRM 缓存 key、触发下一集预取等工作由 app.py 的 Engine 完成，
本模块不直接访问缓存或网络。
"""
from __future__ import annotations

import json
import re
import threading
from urllib.parse import parse_qs, urlsplit

KINDS = {"emby": "Emby", "jellyfin": "Jellyfin", "fnos": "飞牛影视"}

# Emby / Jellyfin / 飞牛影视 的视频播放流路径，
# 例如 /emby/Videos/{itemId}/stream、/Videos/{itemId}/stream.mkv、/Items/{id}/Download。
STREAM_RE = re.compile(
    r"(?i)^(?:/emby)?/(?:videos|items)/([0-9a-f]{32})/(?:stream(?:\.[a-z0-9]{1,8})?|original|download)$"
)

# 客户端上报真实播放位置的接口：Sessions/Playing、Sessions/Playing/Progress、
# Sessions/Playing/Stopped，部分客户端也写成 Users/{uid}/Playing/...。
PROGRESS_RE = re.compile(
    r"(?i)^/(?:emby/|jellyfin/)?(?:sessions|users/[^/]+)/playing(?:/(?:progress|stopped|paused|unpaused))?$"
)

# 识别旧配置中实际属于媒体库反向代理的路由（之前与 STRM 路由混在 routes 里）
_NAME_RE = re.compile(r"(?i)(emby|jellyfin|飞牛|fnos|媒体库|影视服务器|反代|proxy)")
_MEDIA_PORTS = {8005, 8006, 8096, 8920, 4533}


def stream_item(path: str) -> str | None:
    m = STREAM_RE.match(path.split("?", 1)[0])
    return m.group(1).lower() if m else None


def is_progress_path(path: str) -> bool:
    return bool(PROGRESS_RE.match(path.split("?", 1)[0].rstrip("/")))


def play_cache_path(path: str) -> str:
    """媒体库播放流按条目 ID 归一化缓存路径，避免不同查询参数/路径前缀生成不同 key。"""
    item = stream_item(path)
    return f"/__emby__/{item}" if item else path


def parse_progress(path: str, body: bytes) -> dict | None:
    """解析客户端进度上报体，返回 {item_id, sec, paused, stopped}；无效时返回 None。"""
    try:
        data = json.loads(body.decode("utf-8", "replace")) if body else {}
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    item_id = str(data.get("ItemId") or data.get("MediaSourceId") or "").strip().lower()
    if not item_id:
        return None
    low = path.split("?", 1)[0].lower().rstrip("/")
    stopped = low.endswith("/stopped")
    paused = bool(data.get("IsPaused")) or stopped
    try:
        ticks = int(data.get("PositionTicks"))
    except (TypeError, ValueError):
        ticks = None
    sec = ticks / 10000000.0 if ticks is not None and ticks >= 0 else None
    return {"item_id": item_id, "sec": sec, "paused": paused, "stopped": stopped}


def normalize_kind(raw) -> str:
    s = str(raw or "").strip().lower()
    return s if s in KINDS else ""


def guess_kind(name: str = "", target: str = "") -> str:
    text = f"{name} {target}".lower()
    if "jellyfin" in text:
        return "jellyfin"
    if "飞牛" in text or "fnos" in text:
        return "fnos"
    return "emby"


def looks_like_library(name: str = "", target: str = "") -> bool:
    """旧配置兼容：判断一条路由是否其实是媒体库反向代理。"""
    if _NAME_RE.search(str(name or "")):
        return True
    raw = str(target or "").strip()
    if not raw:
        return False
    try:
        u = urlsplit(raw if "://" in raw else "http://" + raw)
        return u.port in _MEDIA_PORTS
    except Exception:
        return False


def api_headers(info: dict, app_version: str) -> dict:
    """构造向媒体库查询条目信息所需的认证头。"""
    hdrs = {"Accept": "application/json"}
    auth = str(info.get("auth") or "")
    if not auth:
        parts = [
            'MediaBrowser Client="StrmCache"',
            'Device="StrmCache"',
            'DeviceId="strmcache"',
            f'Version="{app_version}"',
        ]
        if info.get("token"):
            parts.append(f'Token="{info["token"]}"')
        if info.get("user_id"):
            parts.append(f'UserId="{info["user_id"]}"')
        auth = ", ".join(parts)
    hdrs["X-Emby-Authorization"] = auth
    if info.get("token"):
        hdrs["X-Emby-Token"] = str(info["token"])
    return hdrs


class ProxyState:
    """进程内的媒体库会话状态：按媒体库 target 保存认证信息及 itemId 解析结果。"""

    def __init__(self):
        self._lock = threading.RLock()
        self.auth: dict[str, dict] = {}
        self.items: dict[tuple[str, str], tuple[str, str, str]] = {}
        self.titles: dict[str, str] = {}  # 无扩展名相对路径 -> 媒体库官方标题

    def remember_auth(self, target: str, headers, raw_path: str) -> bool:
        """从客户端请求头/URL 捕获媒体库认证信息，供服务端解析 itemId -> STRM 路径。"""
        try:
            auth = str(headers.get("X-Emby-Authorization") or headers.get("Authorization") or "")
            token = str(headers.get("X-Emby-Token") or headers.get("X-MediaBrowser-Token") or "")
            q = parse_qs(urlsplit(raw_path).query)
            uid = (q.get("UserId") or q.get("userId") or [""])[0]
            if not token:
                token = (q.get("api_key") or q.get("X-Emby-Token") or [""])[0]
            if auth:
                m = re.search(r'(?i)\bToken="?([^",\s]+)', auth)
                if m:
                    token = m.group(1)
                m2 = re.search(r'(?i)\bUserId="?([^",\s]+)', auth)
                if m2 and not uid:
                    uid = m2.group(1)
            if not auth and not token:
                return False
            with self._lock:
                cur = dict(self.auth.get(target) or {})
                if auth:
                    cur["auth"] = auth
                if token:
                    cur["token"] = token
                if uid:
                    cur["user_id"] = uid
                self.auth[target] = cur
            return True
        except Exception:
            return False

    def auth_for(self, target: str) -> dict:
        with self._lock:
            return dict(self.auth.get(target) or {})

    def get_item(self, target: str, item_id: str):
        with self._lock:
            return self.items.get((target, item_id))

    def put_item(self, target: str, item_id: str, resolved: tuple[str, str, str]):
        with self._lock:
            self.items[(target, item_id)] = resolved

    def put_title(self, key: str, title: str):
        with self._lock:
            self.titles[key] = title
