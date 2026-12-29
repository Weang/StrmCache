#!/usr/bin/env python3
"""StrmCache 桌面启动器：启动后台服务，常驻系统托盘，并自动打开默认浏览器。

打包后为 macOS .app / Windows 安装包；也支持直接用 Python 运行：
    python3 desktop/strmcache_desktop.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)


def asset_path(name: str) -> str:
    if getattr(sys, "frozen", False):
        base = os.path.join(getattr(sys, "_MEIPASS", os.path.dirname(sys.executable)), "assets")
    else:
        base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")
    return os.path.join(base, name)


def server_alive(port: int) -> bool:
    """本机管理端口是否已是正在运行的 StrmCache 实例。"""
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api/overview", headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=1.2) as resp:
            if resp.status != 200:
                return False
            data = json.loads(resp.read().decode("utf-8", "replace"))
            return isinstance(data, dict) and "version" in data and "cache" in data
    except Exception:
        return False


def open_browser(url: str):
    if os.environ.get("STRMCACHE_NO_BROWSER") == "1":
        return
    try:
        webbrowser.open(url, new=2)
    except Exception:
        pass


def alert(title: str, message: str):
    """窗口模式下没有控制台，使用系统原生弹窗提示错误。"""
    try:
        if sys.platform == "darwin":
            esc = message.replace("\\", "\\\\").replace('"', '\\"')
            script = (
                f'display dialog "{esc}" with title "{title}" '
                'buttons {"好"} default button 1 with icon caution'
            )
            subprocess.run(["osascript", "-e", script], check=False, timeout=15)
            return
        if os.name == "nt":
            import ctypes
            ctypes.windll.user32.MessageBoxW(None, message, title, 0x10)
            return
    except Exception:
        pass
    print(f"{title}: {message}", file=sys.stderr)


def open_data_dir(path: str):
    try:
        os.makedirs(path, exist_ok=True)
        if sys.platform == "darwin":
            subprocess.Popen(["open", path])
        elif os.name == "nt":
            os.startfile(path)  # type: ignore[attr-defined]
        else:
            subprocess.Popen(["xdg-open", path])
    except Exception:
        pass


def main() -> int:
    import app

    url = f"http://127.0.0.1:{app.ADMIN_PORT}"
    # 已有实例在运行：直接打开管理界面，不再重复启动服务
    if server_alive(app.ADMIN_PORT):
        open_browser(url)
        return 0

    try:
        hub = app.start_app()
    except Exception as e:  # noqa: BLE001
        alert("StrmCache 启动失败", f"{e}")
        return 1
    if hub.admin_server is None:
        app.shutdown_app(hub)
        alert(
            "StrmCache 启动失败",
            f"管理端口 {app.ADMIN_PORT} 无法监听（可能被其他程序占用）。\n可通过环境变量 ADMIN_PORT 更换端口后重试。",
        )
        return 1

    ready = False
    for _ in range(80):
        if server_alive(app.ADMIN_PORT):
            ready = True
            break
        time.sleep(0.1)
    if not ready:
        app.shutdown_app(hub)
        alert("StrmCache 启动失败", f"管理界面未在预期时间内就绪：{url}")
        return 1

    # 启动后自动用默认浏览器打开管理界面
    open_browser(url)

    try:
        import pystray
        from PIL import Image
    except Exception as e:  # noqa: BLE001
        app.shutdown_app(hub)
        alert("StrmCache 启动失败", f"无法加载托盘组件：{e}")
        return 1

    icon_image = Image.open(asset_path("tray.png"))

    def on_open(icon, item):
        open_browser(url)

    def on_open_data(icon, item):
        open_data_dir(app.DATA_DIR)

    def on_quit(icon, item):
        icon.stop()

    menu = pystray.Menu(
        pystray.MenuItem("打开管理界面", on_open, default=True),
        pystray.MenuItem("打开数据目录", on_open_data),
        pystray.Menu.SEPARATOR,
        pystray.MenuItem("退出 StrmCache", on_quit),
    )
    icon = pystray.Icon("StrmCache", icon_image, f"StrmCache {app.APP_VERSION} · {url}", menu)

    # 冒烟测试用：设置 STRMCACHE_AUTO_EXIT 秒数后自动退出托盘（正常使用无需设置）
    auto_exit = os.environ.get("STRMCACHE_AUTO_EXIT", "").strip()
    if auto_exit:
        try:
            threading.Timer(float(auto_exit), lambda: icon.stop()).start()
        except ValueError:
            pass

    try:
        icon.run()
    finally:
        app.shutdown_app(hub)
        try:
            if hub.admin_server is not None:
                hub.admin_server.server_close()
        except Exception:
            pass
        os._exit(0)


if __name__ == "__main__":
    sys.exit(main())
