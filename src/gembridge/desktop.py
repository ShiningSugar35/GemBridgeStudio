"""Lightweight native desktop window for GemBridge Studio (Edge WebView2 via pywebview)."""

from __future__ import annotations

import argparse
import contextlib
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx

from gembridge import paths, runtime
from gembridge.cli import (
    _bootstrap_runtime,
    _default_state_dir,
    _effective_endpoint,
    make_tray_visibility_callbacks,
)
from gembridge.ui import GemBridgeTray, TrayActions, build_full_app

APP_TITLE = "GemBridge Studio"
ICON_PATH = Path(__file__).resolve().parent / "ui" / "gembridge.ico"


def _focus_window_win32(title: str = APP_TITLE) -> None:
    if sys.platform != "win32":
        return
    try:
        import ctypes

        user32 = ctypes.windll.user32  # type: ignore[attr-defined]
        hwnd = user32.FindWindowW(None, title)
        if hwnd:
            user32.ShowWindowAsync(hwnd, 9)  # SW_RESTORE (non-blocking)
            user32.SetForegroundWindow(hwnd)
    except (OSError, AttributeError):
        return


def _try_show_existing(info: runtime.InstanceInfo) -> bool:
    try:
        with httpx.Client(timeout=2.0, trust_env=False) as client:
            resp = client.post(f"http://{info.host}:{info.port}/api/system/show", json={})
        if resp.status_code == 200 and bool(resp.json().get("shown")):
            return True
    except (httpx.HTTPError, ValueError):
        return False
    return False


def _folder_dialog_const(webview_mod: Any) -> Any:
    file_dialog = getattr(webview_mod, "FileDialog", None)
    if file_dialog is not None and hasattr(file_dialog, "FOLDER"):
        return file_dialog.FOLDER
    return getattr(webview_mod, "FOLDER_DIALOG", 20)


class DesktopJSBridge:
    """Small native bridge exposed as window.pywebview.api inside the desktop window.

    The pywebview Window handle MUST stay in a private attribute: pywebview introspects
    every public attribute of the js_api object recursively when injecting the JS bridge,
    and walking into the Window object graph (which holds modules, GUI proxies and back-references)
    pegs the CPU/GIL indefinitely, freezing both the WebView2 window and the uvicorn event loop.
    """

    def __init__(self) -> None:
        self._window: Any = None

    def attach(self, window: Any) -> None:
        self._window = window

    def pick_folder(self) -> str:
        if self._window is None:
            return ""
        import webview

        result = self._window.create_file_dialog(_folder_dialog_const(webview))
        if not result:
            return ""
        return str(result[0])

    def open_external(self, url: str) -> bool:
        """Open an https:// URL in the user's system default browser."""
        import webbrowser

        target = str(url or "").strip()
        if not target.startswith("https://"):
            return False
        return bool(webbrowser.open(target))

    def _hwnd(self) -> int:
        if sys.platform != "win32":
            return 0
        try:
            import ctypes

            return int(ctypes.windll.user32.FindWindowW(None, APP_TITLE))  # type: ignore[attr-defined]
        except (OSError, AttributeError):
            return 0

    def window_minimize(self) -> None:
        if hwnd := self._hwnd():
            import ctypes

            ctypes.windll.user32.ShowWindow(hwnd, 6)  # SW_MINIMIZE  # type: ignore[attr-defined]

    def window_toggle_maximize(self) -> None:
        if hwnd := self._hwnd():
            import ctypes

            user32 = ctypes.windll.user32  # type: ignore[attr-defined]
            user32.ShowWindow(hwnd, 9 if user32.IsZoomed(hwnd) else 3)

    def window_close(self) -> None:
        if hwnd := self._hwnd():
            import ctypes

            ctypes.windll.user32.PostMessageW(hwnd, 0x0010, 0, 0)  # WM_CLOSE  # type: ignore[attr-defined]

    def window_drag(self) -> None:
        if hwnd := self._hwnd():
            import ctypes

            class _POINT(ctypes.Structure):
                _fields_ = [("x", ctypes.c_long), ("y", ctypes.c_long)]

            user32 = ctypes.windll.user32  # type: ignore[attr-defined]
            pt = _POINT()
            user32.GetCursorPos(ctypes.byref(pt))
            lparam = ((int(pt.y) & 0xFFFF) << 16) | (int(pt.x) & 0xFFFF)
            user32.ReleaseCapture()
            user32.PostMessageW(hwnd, 0x00A1, 2, lparam)  # WM_NCLBUTTONDOWN / HTCAPTION

    def window_begin_resize(self, edge: str, sx: int, sy: int, dpr: float = 1.0) -> None:
        hwnd = self._hwnd()
        if not hwnd:
            return
        try:
            import ctypes
            from ctypes import wintypes

            rect = wintypes.RECT()
            ctypes.windll.user32.GetWindowRect(hwnd, ctypes.byref(rect))  # type: ignore[attr-defined]
            self._resize_state = {
                "hwnd": hwnd,
                "edge": edge,
                "sx": float(sx),
                "sy": float(sy),
                "dpr": max(0.5, float(dpr or 1.0)),
                "l": rect.left,
                "t": rect.top,
                "r": rect.right,
                "b": rect.bottom,
            }
        except (OSError, AttributeError):
            self._resize_state = None

    def window_resize(self, sx: int, sy: int) -> None:
        st = getattr(self, "_resize_state", None)
        if not st or sys.platform != "win32":
            return
        import ctypes

        dx = int((float(sx) - st["sx"]) * st["dpr"])
        dy = int((float(sy) - st["sy"]) * st["dpr"])
        l, t, r, b = st["l"], st["t"], st["r"], st["b"]
        edge = st["edge"]
        if "e" in edge:
            r = max(l + 420, r + dx)
        if "w" in edge:
            l = min(r - 420, l + dx)
        if "s" in edge:
            b = max(t + 280, b + dy)
        if "n" in edge:
            t = min(b - 280, t + dy)
        ctypes.windll.user32.SetWindowPos(  # type: ignore[attr-defined]
            st["hwnd"], 0, l, t, r - l, b - t, 0x0004 | 0x0010
        )


def _run_webview_only(
    url: str,
    *,
    title: str = APP_TITLE,
    use_tray: bool = True,
    minimized: bool = False,
    remote_pid: int | None = None,
    state_dir: Path | None = None,
) -> int:
    """Open the native desktop shell + system tray pointing at an already-running headless GemBridge."""
    import webview

    sdir = state_dir or _default_state_dir()
    base_url = url.rstrip("/")
    bridge = DesktopJSBridge()
    state = {"quitting": False, "visible_cache": False}
    win_holder: dict[str, Any] = {"window": None, "tray": None}

    def _local_api(method: str, path: str, payload: dict[str, Any] | None = None) -> dict[str, Any] | None:
        try:
            with httpx.Client(timeout=4.0, trust_env=False) as client:
                if method == "GET":
                    resp = client.get(f"{base_url}{path}")
                else:
                    resp = client.post(f"{base_url}{path}", json=payload or {})
            if resp.status_code == 200:
                data = resp.json()
                return data if isinstance(data, dict) else {}
        except (httpx.HTTPError, ValueError):
            return None
        return None

    def show_window() -> None:
        w = win_holder["window"]
        if w is None:
            return

        def _restore() -> None:
            with contextlib.suppress(Exception):
                w.show()
                w.restore()
            _focus_window_win32()

        threading.Thread(target=_restore, daemon=True, name="gembridge-attached-show").start()

    def _close_shell() -> None:
        if state["quitting"]:
            return
        state["quitting"] = True
        tray_obj = win_holder["tray"]
        if tray_obj is not None:
            with contextlib.suppress(Exception):
                tray_obj.stop()
        w = win_holder["window"]
        if w is not None:
            with contextlib.suppress(Exception):
                w.destroy()

    def _quit_remote_and_shell() -> None:
        if state["quitting"]:
            return
        _local_api("POST", "/api/system/shutdown")
        _close_shell()

    def _restart_into_unified_desktop() -> None:
        if state["quitting"]:
            return
        # Upgrade attached+headless split into a unified single-process desktop+tray instance.
        wait_pid = remote_pid
        if wait_pid is None:
            inst = runtime.read_instance(sdir)
            wait_pid = inst.pid if inst is not None else None
        if wait_pid is not None:
            with contextlib.suppress(OSError):
                runtime.spawn_detached(
                    runtime.desktop_argv(tray=use_tray, wait_for_exit=wait_pid),
                    log_path=sdir / "logs" / "gembridge.log",
                    cwd=paths.project_root(),
                )
                _local_api("POST", "/api/system/shutdown")
                _close_shell()
                return
        _local_api("POST", "/api/system/restart", {"open_browser": False})
        _close_shell()

    def _is_bg_visible() -> bool:
        ov = _local_api("GET", "/api/overview")
        if isinstance(ov, dict) and "background_visible" in ov:
            state["visible_cache"] = bool(ov["background_visible"])
        return bool(state["visible_cache"])

    def _toggle_bg_visible() -> bool:
        target = not _is_bg_visible()
        res = _local_api("POST", "/api/accounts/visibility", {"visible": target})
        if isinstance(res, dict) and "visible" in res:
            state["visible_cache"] = bool(res["visible"])
        else:
            state["visible_cache"] = target
        return bool(state["visible_cache"])

    enable_tray = bool(use_tray and sys.platform == "win32")
    tray: GemBridgeTray | None = None
    if enable_tray:
        tray = GemBridgeTray(
            TrayActions(
                console_url=f"{base_url}/",
                open_console=show_window,
                toggle_visibility=_toggle_bg_visible,
                is_background_visible=_is_bg_visible,
                graceful_quit=_quit_remote_and_shell,
                restart=_restart_into_unified_desktop,
            )
        )
        win_holder["tray"] = tray
        if tray.is_supported():
            threading.Thread(
                target=tray.run_blocking, daemon=True, name="gembridge-attached-tray"
            ).start()

    win = webview.create_window(
        title,
        url,
        js_api=bridge,
        width=1180,
        height=820,
        min_size=(840, 560),
        frameless=True,
        easy_drag=False,
        hidden=bool(minimized),
        background_color="#f4f6f9",
    )
    bridge.attach(win)
    win_holder["window"] = win

    def _on_closing() -> bool:
        if state["quitting"] or not (enable_tray and tray is not None and tray.is_supported()):
            _close_shell()
            return True
        win.hide()
        return False

    win.events.closing += _on_closing

    def _watch_remote() -> None:
        failures = 0
        while not state["quitting"]:
            time.sleep(3.0)
            if state["quitting"]:
                return
            if _local_api("GET", "/health") is None:
                failures += 1
                if failures >= 3:
                    _close_shell()
                    return
            else:
                failures = 0

    threading.Thread(target=_watch_remote, daemon=True, name="gembridge-attached-watch").start()
    webview.start(icon=str(ICON_PATH) if ICON_PATH.is_file() else None)
    _close_shell()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="gembridge-desktop", description="GemBridge Studio Desktop")
    parser.add_argument("--workspace", help="Primary workspace root directory.")
    parser.add_argument("--host", help="Bind host override.")
    parser.add_argument("--port", type=int, help="Bind port override.")
    parser.add_argument("--no-tray", action="store_true", help="Disable system tray icon.")
    parser.add_argument(
        "--minimized",
        action="store_true",
        help="Start hidden in the system tray without opening a foreground window.",
    )
    parser.add_argument("--wait-for-exit", type=int, help=argparse.SUPPRESS)
    return parser


def _show_error_dialog(message: str) -> None:
    if sys.platform == "win32":
        try:
            import ctypes

            ctypes.windll.user32.MessageBoxW(None, message, APP_TITLE, 0x10)  # type: ignore[attr-defined]
            return
        except (OSError, AttributeError):
            pass
    print(message, file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        import webview
    except ImportError:
        from gembridge.cli import main as cli_main

        return cli_main(["launch"])

    ws = Path(args.workspace).resolve() if args.workspace else None
    state_dir = _default_state_dir()
    _cfg0, host, port = _effective_endpoint(state_dir, cli_port=args.port, cli_host=args.host)

    if args.wait_for_exit:
        runtime.wait_until(lambda: not runtime.pid_alive(args.wait_for_exit), 45.0)
        runtime.wait_until(lambda: not runtime.port_in_use(host, port), 20.0)

    existing = runtime.find_running_instance(state_dir, host, port)
    if existing is not None:
        if _try_show_existing(existing):
            return 0
        return _run_webview_only(
            existing.url,
            use_tray=not args.no_tray,
            minimized=bool(args.minimized),
            remote_pid=existing.pid,
            state_dir=state_dir,
        )

    if runtime.port_in_use(host, port):
        _show_error_dialog(
            f"端口 {port} 已被其他程序占用。\n\n请关闭占用程序，或通过命令行指定 --port 启动。"
        )
        return 1

    import uvicorn

    cfg, cfg_store, hub, tunnel_mgr, pool = _bootstrap_runtime(
        ws,
        state_dir=state_dir,
        port_override=args.port,
    )
    port = cfg.listen_port
    console_url = f"http://{runtime.probe_host(host)}:{port}/"
    app = build_full_app(
        hub,
        config_store=cfg_store,
        tunnel_manager=tunnel_mgr,
        worker_pool=pool,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host=host, port=port, log_level="warning", timeout_graceful_shutdown=5)
    )

    state = {"quitting": False}
    bridge = DesktopJSBridge()
    win_holder: dict[str, Any] = {"window": None, "tray": None}

    def show_window() -> None:
        w = win_holder["window"]
        if w is None:
            return

        def _restore() -> None:
            control.minimized = False
            with contextlib.suppress(Exception):
                w.show()
                w.restore()
            _focus_window_win32()

        threading.Thread(target=_restore, daemon=True, name="gembridge-show").start()

    def shutdown_all() -> None:
        if state["quitting"]:
            return
        state["quitting"] = True
        with contextlib.suppress(Exception):
            runtime.clear_instance(state_dir, pid=os.getpid())
        mark = getattr(app.state, "mark_shutting_down", None)
        if callable(mark):
            with contextlib.suppress(Exception):
                mark()
        server.should_exit = True
        tray_obj = win_holder["tray"]
        if tray_obj is not None:
            with contextlib.suppress(Exception):
                tray_obj.stop()
        w = win_holder["window"]
        if w is not None:
            with contextlib.suppress(Exception):
                w.destroy()

    def restart_all() -> None:
        if state["quitting"]:
            return
        mark = getattr(app.state, "mark_shutting_down", None)
        if callable(mark):
            with contextlib.suppress(Exception):
                mark()
        control.spawn_successor()
        shutdown_all()

    control = runtime.ServerControl(
        state_dir=state_dir,
        host=host,
        workspace=ws,
        tray=not args.no_tray,
        host_arg=args.host,
        desktop=True,
        minimized=bool(args.minimized),
        enable_exit_watchdog=True,
        on_show=show_window,
        on_shutdown=shutdown_all,
    )
    control.server = server
    app.state.control = control

    runtime.write_instance(state_dir, pid=os.getpid(), host=runtime.probe_host(host), port=port)
    srv_thread = threading.Thread(target=server.run, daemon=True, name="gembridge-uvicorn")
    srv_thread.start()
    try:
        if not runtime.wait_for_health(host, port, timeout_s=20.0):
            _show_error_dialog("GemBridge 后台服务启动超时，请检查日志。")
            shutdown_all()
            return 1

        use_tray = bool(not args.no_tray and sys.platform == "win32")
        tray: GemBridgeTray | None = None
        if use_tray:
            is_vis, toggle_vis = make_tray_visibility_callbacks(app, pool)
            tray = GemBridgeTray(
                TrayActions(
                    console_url=console_url,
                    hub_url_provider=lambda: f"{console_url.rstrip('/')}/mcp/hub/{hub.auth.hub_key}",
                    starter_prompt_provider=lambda: (
                        f"@{cfg.app_name} 先用 list_workspaces 确认连接，再帮我检查当前项目结构与待办事项。"
                    ),
                    open_console=show_window,
                    toggle_visibility=toggle_vis,
                    is_background_visible=is_vis,
                    graceful_quit=shutdown_all,
                    restart=restart_all,
                )
            )
            win_holder["tray"] = tray
            if tray.is_supported():
                threading.Thread(
                    target=tray.run_blocking, daemon=True, name="gembridge-tray"
                ).start()

        window = webview.create_window(
            APP_TITLE,
            console_url,
            js_api=bridge,
            width=1180,
            height=820,
            min_size=(840, 560),
            frameless=True,
            easy_drag=False,
            hidden=bool(args.minimized and use_tray and tray is not None and tray.is_supported()),
            background_color="#f4f6f9",
        )
        bridge.attach(window)
        win_holder["window"] = window

        def _on_closing() -> bool:
            if state["quitting"] or not (use_tray and tray is not None and tray.is_supported()):
                shutdown_all()
                return True
            window.hide()
            return False

        window.events.closing += _on_closing

        def _watch_server() -> None:
            srv_thread.join()
            if not state["quitting"]:
                shutdown_all()

        threading.Thread(target=_watch_server, daemon=True, name="gembridge-watch").start()
        webview.start(icon=str(ICON_PATH) if ICON_PATH.is_file() else None)
        shutdown_all()
        srv_thread.join(timeout=8.0)
    finally:
        runtime.clear_instance(state_dir, pid=os.getpid())
    return 0


def _record_crash() -> None:
    """Persist and surface unexpected desktop crashes (pythonw has no console)."""
    import traceback

    text = traceback.format_exc()
    with contextlib.suppress(Exception):
        log_dir = _default_state_dir() / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        (log_dir / "desktop-crash.log").write_text(text, encoding="utf-8")
    _show_error_dialog("GemBridge 启动失败，错误详情已写入日志：\n\n" + text[-1200:])


if __name__ == "__main__":
    try:
        exit_code = main()
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001 - last-resort guard for the no-console pythonw entry point
        _record_crash()
        exit_code = 1
    raise SystemExit(exit_code)
