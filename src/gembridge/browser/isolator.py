"""Cross-platform DesktopIsolator: Win64/Win32 hidden desktop + Linux Xvfb."""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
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

    def supports_background_isolation(self) -> bool:
        """Return True when this platform can run workers without any foreground window."""
        if self.platform_name == "win32":
            return True
        return bool(self._which("Xvfb"))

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
        si.lpDesktop = desktop_name if "\\" in desktop_name else f"WinSta0\\{desktop_name}"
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
        launch_argv = list(argv)
        # Chrome ignores SW_SHOWMINNOACTIVE for first window: force headless + offscreen fallback.
        if launch_argv and not any(a.startswith("--headless") for a in launch_argv):
            launch_argv[1:1] = ["--headless=new", "--window-position=-32000,-32000"]
        kwargs: dict[str, Any] = {"env": dict(env)}
        if self.platform_name == "win32" and hasattr(subprocess, "STARTUPINFO"):
            si = subprocess.STARTUPINFO()
            si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            si.wShowWindow = _SW_SHOWMINNOACTIVE
            kwargs["startupinfo"] = si
        proc = self._popen_factory(launch_argv, **kwargs)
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
        """Terminate full browser process tree and release desktop/process/thread handles."""
        if proc is None:
            return
        if self.platform_name == "win32" and proc.pid:
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                    capture_output=True,
                    timeout=5,
                    check=False,
                )
        for handle in (proc.popen, proc.wm_popen, proc.xvfb_popen):
            if handle is not None:
                with contextlib.suppress(OSError, AttributeError):
                    handle.terminate()
        if self.platform_name == "win32":
            if proc.process_handle is not None or proc.thread_handle is not None:
                with contextlib.suppress(OSError, AttributeError):
                    kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
                    if proc.process_handle is not None:
                        kernel32.TerminateProcess(proc.process_handle, 0)
                        kernel32.CloseHandle(proc.process_handle)
                    if proc.thread_handle is not None:
                        kernel32.CloseHandle(proc.thread_handle)
                proc.process_handle = None
                proc.thread_handle = None
            if proc.desktop_handle is not None:
                with contextlib.suppress(OSError, AttributeError):
                    user32 = ctypes.windll.user32  # type: ignore[attr-defined]
                    user32.CloseDesktop(proc.desktop_handle)
                proc.desktop_handle = None

    @staticmethod
    def _profile_lock_available(lock_path: Path) -> bool:
        """Return True if lockfile is absent or can be opened with exclusive share mode (0)."""
        if not lock_path.exists():
            return True
        if os.name != "nt":
            return True
        try:
            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            kernel32.CreateFileW.argtypes = [
                ctypes.c_wchar_p,
                ctypes.c_uint32,
                ctypes.c_uint32,
                ctypes.c_void_p,
                ctypes.c_uint32,
                ctypes.c_uint32,
                ctypes.c_void_p,
            ]
            kernel32.CreateFileW.restype = ctypes.c_void_p
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            handle = kernel32.CreateFileW(str(lock_path), 0xC0000000, 0, None, 3, 0x80, None)
            invalid = ctypes.c_void_p(-1).value
            if not handle or handle == invalid:
                return kernel32.GetLastError() == 2  # ERROR_FILE_NOT_FOUND
            kernel32.CloseHandle(handle)
            return True
        except (OSError, AttributeError):
            return False

    def _kill_profile_browser_processes(self, profile_dir: Path) -> None:
        """Kill ONLY chrome/msedge/brave processes bound to --user-data-dir=<profile_dir>."""
        target_norm = os.path.normcase(os.path.normpath(str(profile_dir)))
        ps_cmd = (
            "[Console]::OutputEncoding=[Text.Encoding]::UTF8;"
            "Get-CimInstance Win32_Process -Filter \"Name='chrome.exe' OR Name='msedge.exe' OR Name='brave.exe'\" "
            "| Select-Object ProcessId,Name,CommandLine | ConvertTo-Json -Compress"
        )
        try:
            proc = subprocess.run(
                ["powershell", "-NoProfile", "-Command", ps_cmd],
                capture_output=True,
                timeout=5,
                check=False,
                encoding="utf-8",
                errors="replace",
            )
            data = json.loads(proc.stdout or "[]") if proc.stdout.strip() else []
        except (OSError, subprocess.SubprocessError, ValueError):
            return
        entries = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
        pids: list[int] = []
        for item in entries:
            if not isinstance(item, dict):
                continue
            exe_name = str(item.get("Name") or "").strip().lower()
            cmdline = str(item.get("CommandLine") or "")
            if exe_name not in ("chrome.exe", "msedge.exe", "brave.exe") or not cmdline:
                continue
            matched = False
            for m in re.finditer(r'--user-data-dir=(?:"([^"]+)"|([^\s"]+))', cmdline):
                raw_dir = m.group(1) or m.group(2) or ""
                if os.path.normcase(os.path.normpath(raw_dir.strip())) == target_norm:
                    matched = True
                    break
            if not matched:
                continue
            try:
                pid = int(item.get("ProcessId") or 0)
            except (TypeError, ValueError):
                continue
            if pid > 0 and pid != os.getpid() and pid not in pids:
                pids.append(pid)
        for pid in pids:
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(pid)],
                    capture_output=True,
                    timeout=5,
                    check=False,
                )

    def cleanup_profile_locks(self, profile_dir: Path, *, timeout_s: float = 2.5) -> None:
        """Wait for singleton lockfile release, killing only this profile's stale browsers."""
        if self.platform_name != "win32":
            return
        profile = Path(profile_dir)
        lock_path = profile / "lockfile"
        deadline = time.monotonic() + max(0.0, float(timeout_s))
        while not self._profile_lock_available(lock_path):
            if time.monotonic() >= deadline:
                break
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        if not self._profile_lock_available(lock_path):
            self._kill_profile_browser_processes(profile)
            time.sleep(0.3)

    def _process_exited(self, proc: IsolatedProcess) -> bool:
        if proc.popen is not None and callable(getattr(proc.popen, "poll", None)):
            return proc.popen.poll() is not None
        if not proc.pid:
            return True
        if self.platform_name != "win32":
            try:
                os.kill(proc.pid, 0)
                return False
            except ProcessLookupError:
                return True
            except PermissionError:
                return False
            except OSError:
                return True
        try:
            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            handle = proc.process_handle
            own_handle = False
            if not handle:
                handle = kernel32.OpenProcess(0x1000, False, int(proc.pid))
                own_handle = bool(handle)
            if not handle:
                return True
            exit_code = ctypes.c_uint32(0)
            ok = kernel32.GetExitCodeProcess(ctypes.c_void_p(handle), ctypes.byref(exit_code))
            if own_handle:
                kernel32.CloseHandle(ctypes.c_void_p(handle))
            if not ok:
                return False
            return exit_code.value != 259  # STILL_ACTIVE
        except (OSError, AttributeError):
            return False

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
        deadline = time.monotonic() + 1.5
        while current is not None and not self._process_exited(current):
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.1)
        self.terminate(current)
        return self.launch(
            argv,
            visible=to_visible,
            desktop_name=desktop_name,
            display_num=display_num,
            env=env,
        )
