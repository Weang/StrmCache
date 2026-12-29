# -*- mode: python ; coding: utf-8 -*-
import os
import sys

from PyInstaller.utils.hooks import collect_submodules

ROOT = os.path.abspath(os.path.join(SPECPATH, ".."))
ICON = os.path.join(ROOT, "desktop", "assets", "icon.icns" if sys.platform == "darwin" else "icon.ico")

datas = [
    (os.path.join(ROOT, "web"), "web"),
    (os.path.join(ROOT, "desktop", "assets", "tray.png"), "assets"),
]
hiddenimports = ["app", "media_proxy"] + collect_submodules("pystray")

a = Analysis(
    [os.path.join(ROOT, "desktop", "strmcache_desktop.py")],
    pathex=[ROOT],
    binaries=[],
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=["tkinter", "unittest", "pydoc"],
    noarchive=False,
)

pyz = PYZ(a.pure)

exe_kwargs = {}
if os.name == "nt":
    exe_kwargs["version"] = os.path.join(ROOT, "desktop", "version_info.txt")

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="StrmCache",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon=ICON,
    **exe_kwargs,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name="StrmCache",
)

if sys.platform == "darwin":
    app = BUNDLE(
        coll,
        name="StrmCache.app",
        icon=ICON,
        bundle_identifier="com.weang.strmcache",
        info_plist={
            "CFBundleDisplayName": "StrmCache",
            "CFBundleName": "StrmCache",
            "CFBundleShortVersionString": "1.0.0",
            "CFBundleVersion": "1.0.0",
            "LSUIElement": True,
            "NSHighResolutionCapable": True,
            "LSMinimumSystemVersion": "11.0",
            "NSHumanReadableCopyright": "Weang · StrmCache",
        },
    )
