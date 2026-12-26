"""Cross-platform DesktopIsolator: Win64/Win32 hidden desktop + Linux Xvfb."""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import os
import shutil
import subprocess
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

IsolationMode = Literal["win_hidden_desktop", "win_minimized", "linux_xvfb", "visible"]

ISOLATION_LABELS: dict[IsolationMode, str] = {
    "win_hidden_desktop": "Windows 原生后台隔离桌面",
    "win_minimized": "最小化兼容后台",
    "linux_xvfb": "Linux Xvfb 虚拟显示隔离",
    "visible": "可见验证窗口",
}

VISIBILITY_OVERRIDE_JS = (
    "(() => {"
    "  try {"
    "    Object.defineProperty(document, 'visibilityState', {get: () => 'visible', configurable: true});"
    "    Object.defineProperty(document, 'hidden', {get: () => false, configurable: true});"
    "    document.dispatchEvent(new Event('visibilitychange'));"
    "  } catch (_) {}"
    "})();"
)

_SW_SHOWNOACTIVATE = 4
_SW_SHOWMINNOACTIVE = 7
_STARTF_USESHOWWINDOW = 0x00000001
_GENERIC_ALL = 0x10000000


def pointer_width_bits() -> int:
    """Return process pointer width (64 on Win64/x64/ARM64, 32 on Win32)."""
    return ctypes.sizeof(ctypes.c_void_p) * 8


def build_startupinfo_classes() -> tuple[type[ctypes.Structure], type[ctypes.Structure]]:
    """Build pointer-width adaptive STARTUPINFOW & PROCESS_INFORMATION structs."""
    dword = ctypes.c_uint32
    word = ctypes.c_uint16
    handle_t = ctypes.c_void_p
    lpwstr = ctypes.c_wchar_p
    lpbyte = ctypes.c_void_p

    class STARTUPINFOW(ctypes.Structure):
        _fields_ = [
            ("cb", dword),
            ("lpReserved", lpwstr),
            ("lpDesktop", lpwstr),
            ("lpTitle", lpwstr),
            ("dwX", dword),
            ("dwY", dword),
            ("dwXSize", dword),
            ("dwYSize", dword),
            ("dwXCountChars", dword),
            ("dwYCountChars", dword),
            ("dwFillAttribute", dword),
            ("dwFlags", dword),
            ("wShowWindow", word),
            ("cbReserved2", word),
            ("lpReserved2", lpbyte),
            ("hStdInput", handle_t),
            ("hStdOutput", handle_t),
            ("hStdError", handle_t),
        ]

    class PROCESS_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("hProcess", handle_t),
            ("hThread", handle_t),
            ("dwProcessId", dword),
            ("dwThreadId", dword),
        ]

    return STARTUPINFOW, PROCESS_INFORMATION


def build_linux_xvfb_commands(
    display_num: int = 99,
    *,
    screen: str = "1440x900x24",
    which: Callable[[str], str | None] | None = None,
    wm_candidates: tuple[str, ...] = ("openbox", "fluxbox"),
) -> tuple[list[str], list[str] | None]:
    """Build Xvfb display server command and optional lightweight window manager command."""
    lookup = which or shutil.which
    display = f":{int(display_num)}"
    xvfb_cmd = ["Xvfb", display, "-screen", "0", screen, "-nolisten", "tcp"]
    wm_cmd: list[str] | None = None
    for wm in wm_candidates:
        found = lookup(wm)
        if found:
            wm_cmd = [found]
            break
    return xvfb_cmd, wm_cmd


@dataclass(slots=True)
class IsolatedProcess:
    pid: int | None
    mode: IsolationMode
    label: str
    desktop_name: str | None = None
    display: str | None = None
    process_handle: Any = None
    thread_handle: Any = None
    desktop_handle: Any = None
    popen: Any = None
    xvfb_popen: Any = None
    wm_popen: Any = None


def _quote_windows_cmdline(argv: list[str]) -> str:
    return subprocess.list2cmdline(argv)


class DesktopIsolator:
    """Launches Chromium isolated from user focus, with 1-click visible handoff."""

    def __init__(
        self,
        *,
        platform_override: str | None = None,
        which: Callable[[str], str | None] | None = None,
        popen_factory: Callable[..., Any] | None = None,
        win_hidden_launcher: Callable[[list[str], str, Mapping[str, str]], IsolatedProcess] | None = None,
    ) -> None:
        self.platform_name = platform_override or sys.platform
        self._which = which or shutil.which
        self._popen_factory = popen_factory or subprocess.Popen
        self._win_hidden_launcher = win_hidden_launcher

    def _launch_windows_hidden(
        self,
        argv: list[str],
        desktop_name: str,
        env: Mapping[str, str],
    ) -> IsolatedProcess:
        if self._win_hidden_launcher is not None:
            return self._win_hidden_launcher(argv, desktop_name, env)

        user32 = ctypes.windll.user32  # type: ignore[attr-defined]
        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        STARTUPINFOW, PROCESS_INFORMATION = build_startupinfo_classes()

        user32.CreateDesktopW.argtypes = [
            ctypes.c_wchar_p,
            ctypes.c_wchar_p,
            ctypes.c_void_p,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_void_p,
        ]
        user32.CreateDesktopW.restype = ctypes.c_void_p
        user32.CloseDesktop.argtypes = [ctypes.c_void_p]
        user32.CloseDesktop.restype = ctypes.c_int

        kernel32.CreateProcessW.argtypes = [
            ctypes.c_wchar_p,
            ctypes.c_wchar_p,
            ctypes.c_void_p,
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_uint32,
            ctypes.c_void_p,
            ctypes.c_wchar_p,
            ctypes.POINTER(STARTUPINFOW),
            ctypes.POINTER(PROCESS_INFORMATION),
        ]
        kernel32.CreateProcessW.restype = ctypes.c_int

        desk_handle = user32.CreateDesktopW(desktop_name, None, None, 0, _GENERIC_ALL, None)
        if not desk_handle:
            raise OSError(f"CreateDesktopW failed for {desktop_name!r}")

        si = STARTUPINFOW()
        si.cb = ctypes.sizeof(STARTUPINFOW)
        si.lpDesktop = desktop_name
        si.dwFlags = _STARTF_USESHOWWINDOW
        si.wShowWindow = _SW_SHOWNOACTIVATE
        pi = PROCESS_INFORMATION()

        cmdline = ctypes.create_unicode_buffer(_quote_windows_cmdline(argv))
        ok = kernel32.CreateProcessW(
            None,
            cmdline,
            None,
            None,
            0,
            0,
            None,
            None,
            ctypes.byref(si),
            ctypes.byref(pi),
        )
        if not ok:
            user32.CloseDesktop(desk_handle)
            raise OSError(f"CreateProcessW failed with error {ctypes.GetLastError()}")

        return IsolatedProcess(
            pid=int(pi.dwProcessId),
            mode="win_hidden_desktop",
            label=ISOLATION_LABELS["win_hidden_desktop"],
            desktop_name=desktop_name,
            process_handle=pi.hProcess,
            thread_handle=pi.hThread,
            desktop_handle=desk_handle,
        )

    def _launch_windows_minimized(self, argv: list[str], env: Mapping[str, str]) -> IsolatedProcess:
        kwargs: dict[str, Any] = {"env": dict(env)}
        if self.platform_name == "win32" and hasattr(subprocess, "STARTUPINFO"):
            si = subprocess.STARTUPINFO()
            si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            si.wShowWindow = _SW_SHOWMINNOACTIVE
            kwargs["startupinfo"] = si
        proc = self._popen_factory(argv, **kwargs)
        return IsolatedProcess(
            pid=getattr(proc, "pid", None),
            mode="win_minimized",
            label=ISOLATION_LABELS["win_minimized"],
            popen=proc,
        )

    def _launch_linux_xvfb(
        self,
        argv: list[str],
        env: Mapping[str, str],
        *,
        display_num: int = 99,
    ) -> IsolatedProcess:
        xvfb_bin = self._which("Xvfb")
        if not xvfb_bin:
            proc = self._popen_factory(argv, env=dict(env))
            return IsolatedProcess(
                pid=getattr(proc, "pid", None),
                mode="visible",
                label=ISOLATION_LABELS["visible"],
                popen=proc,
            )

        xvfb_cmd, wm_cmd = build_linux_xvfb_commands(display_num, which=self._which)
        xvfb_cmd[0] = xvfb_bin
        display = f":{int(display_num)}"
        xvfb_proc = self._popen_factory(
            xvfb_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_env = dict(env)
        child_env["DISPLAY"] = display
        wm_proc = None
        if wm_cmd:
            with contextlib.suppress(OSError):
                wm_proc = self._popen_factory(
                    wm_cmd,
                    env=child_env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
        browser_proc = self._popen_factory(argv, env=child_env)
        return IsolatedProcess(
            pid=getattr(browser_proc, "pid", None),
            mode="linux_xvfb",
            label=ISOLATION_LABELS["linux_xvfb"],
            display=display,
            popen=browser_proc,
            xvfb_popen=xvfb_proc,
            wm_popen=wm_proc,
        )

    def launch(
        self,
        argv: list[str],
        *,
        visible: bool = False,
        desktop_name: str = "GemBridgeWorkerDesk",
        display_num: int = 99,
        env: Mapping[str, str] | None = None,
    ) -> IsolatedProcess:
        """Launch browser either in hidden background desktop/Xvfb or visible window."""
        runtime_env = dict(env if env is not None else os.environ)
        if visible:
            kwargs: dict[str, Any] = {"env": runtime_env}
            if os.name == "nt":
                kwargs.update(
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    close_fds=True,
                )
            proc = self._popen_factory(argv, **kwargs)
            return IsolatedProcess(
                pid=getattr(proc, "pid", None),
                mode="visible",
                label=ISOLATION_LABELS["visible"],
                popen=proc,
            )

        if self.platform_name == "win32":
            try:
                return self._launch_windows_hidden(argv, desktop_name, runtime_env)
            except OSError:
                return self._launch_windows_minimized(argv, runtime_env)

        return self._launch_linux_xvfb(argv, runtime_env, display_num=display_num)

    def terminate(self, proc: IsolatedProcess | None) -> None:
        """Cleanly terminate browser process and associated Xvfb/WM/desktop handles."""
        if proc is None:
            return
        for handle in (proc.popen, proc.wm_popen, proc.xvfb_popen):
            if handle is not None:
                with contextlib.suppress(OSError):
                    handle.terminate()
        if self.platform_name == "win32" and proc.process_handle is not None:
            with contextlib.suppress(OSError, AttributeError):
                kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
                kernel32.TerminateProcess(proc.process_handle, 0)
                kernel32.CloseHandle(proc.process_handle)
                if proc.thread_handle is not None:
                    kernel32.CloseHandle(proc.thread_handle)
                proc.process_handle = None
                proc.thread_handle = None
        if self.platform_name == "win32" and proc.desktop_handle is not None:
            with contextlib.suppress(OSError, AttributeError):
                user32 = ctypes.windll.user32  # type: ignore[attr-defined]
                user32.CloseDesktop(proc.desktop_handle)
                proc.desktop_handle = None

    async def switch_visibility(
        self,
        current: IsolatedProcess | None,
        argv: list[str],
        *,
        to_visible: bool,
        graceful_close: Callable[[], Awaitable[None]] | None = None,
        desktop_name: str = "GemBridgeWorkerDesk",
        display_num: int = 99,
        env: Mapping[str, str] | None = None,
    ) -> IsolatedProcess:
        """1-click switch between hidden background desktop and visible login/CAPTCHA window."""
        if graceful_close is not None:
            with contextlib.suppress(Exception):
                await graceful_close()
        await asyncio.sleep(0.05)
        self.terminate(current)
        return self.launch(
            argv,
            visible=to_visible,
            desktop_name=desktop_name,
            display_num=display_num,
            env=env,
        )
