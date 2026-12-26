# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller onedir spec: self-contained GemBridge Studio with zero Python dependency."""

import os

from PyInstaller.utils.hooks import collect_submodules

ROOT = os.path.abspath(os.path.join(SPECPATH, ".."))
SRC = os.path.join(ROOT, "src")

datas = [
    (os.path.join(SRC, "gembridge", "ui", "static"), "gembridge/ui/static"),
    (os.path.join(SRC, "gembridge", "ui", "gembridge.ico"), "gembridge/ui"),
]
binaries = []
hiddenimports = (
    collect_submodules("gembridge")
    + collect_submodules("webview")
    + collect_submodules("pystray")
    + ["clr", "clr_loader", "asyncssh", "websockets"]
)

a = Analysis(
    [os.path.join(SRC, "gembridge", "entrypoint.py")],
    pathex=[SRC],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=["pytest", "_pytest", "PyInstaller"],
    noarchive=False,
    optimize=1,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="GemBridge",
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
    icon=os.path.join(SRC, "gembridge", "ui", "gembridge.ico"),
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name="GemBridge",
)
