"""Single-instance management: detect a running GemBridge, spawn detached, restart cleanly."""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from gembridge import paths

INSTANCE_FILE = "instance.json"
LOG_MAX_BYTES = 2 * 1024 * 1024


def replace_file_with_retry(
    src: Path | str,
    dst: Path | str,
    *,
    attempts: int = 8,
    base_delay_s: float = 0.03,
) -> None:
    """Atomically replace dst with src, retrying transient Windows sharing/AV locks."""
    total = max(1, int(attempts))
    for attempt in range(total):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt >= total - 1:
                raise
            time.sleep(base_delay_s * (attempt + 1))


def can_use_desktop_shell() -> bool:
    """Return True on interactive Windows desktops when pywebview is available."""
    if os.name != "nt":
        return False
    headless = os.environ.get("GEMBRIDGE_HEADLESS", "").strip().lower()
    if headless in ("1", "true", "yes", "on"):
        return False
    return importlib.util.find_spec("webview") is not None


@dataclass(frozen=True, slots=True)
class InstanceInfo:
    """A running GemBridge process (pid may be unknown when discovered via /health only)."""

    pid: int | None
    host: str
    port: int

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}/"


def probe_host(host: str) -> str:
    """Wildcard bind addresses are probed/opened via loopback."""
    return "127.0.0.1" if host in ("", "0.0.0.0", "::") else host


def probe_gembridge(host: str, port: int, timeout_s: float = 1.5) -> dict[str, Any] | None:
    """Return /health JSON only if the listener is a live (non-shutting-down) GemBridge."""
    try:
        with httpx.Client(timeout=timeout_s, trust_env=False) as client:
            resp = client.get(f"http://{probe_host(host)}:{port}/health")
        if resp.status_code != 200:
            return None
        data = resp.json()
    except (httpx.HTTPError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("service") != "gembridge":
        return None
    if data.get("status") == "shutting_down":
        return None
    return data


def port_in_use(host: str, port: int, timeout_s: float = 0.5) -> bool:
    """True when something already accepts TCP connections on host:port."""
    try:
        with socket.create_connection((probe_host(host), port), timeout=timeout_s):
            return True
    except OSError:
        return False


def pid_alive(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        handle = kernel32.OpenProcess(0x1000, False, int(pid))  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = wintypes.DWORD()
            ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
            return bool(ok) and code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_instance(state_dir: Path) -> InstanceInfo | None:
    try:
        raw = json.loads((state_dir / INSTANCE_FILE).read_text(encoding="utf-8"))
        return InstanceInfo(pid=int(raw["pid"]), host=str(raw["host"]), port=int(raw["port"]))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def write_instance(state_dir: Path, *, pid: int, host: str, port: int) -> None:
    payload = {"pid": pid, "host": host, "port": port, "started_at": time.time()}
    tmp = state_dir / (INSTANCE_FILE + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=True), encoding="utf-8")
    os.replace(tmp, state_dir / INSTANCE_FILE)


def clear_instance(state_dir: Path, *, pid: int | None = None) -> None:
    """Remove the instance file (only if it still belongs to `pid` when given)."""
    info = read_instance(state_dir)
    if info is None or (pid is not None and info.pid != pid):
        return
    try:
        (state_dir / INSTANCE_FILE).unlink()
    except OSError:
        return


def find_running_instance(state_dir: Path, host: str, port: int) -> InstanceInfo | None:
    """Find a live GemBridge: recorded instance first (it may run on an older port), then host:port."""
    info = read_instance(state_dir)
    if info is not None:
        if pid_alive(info.pid) and probe_gembridge(info.host, info.port) is not None:
            return InstanceInfo(info.pid, probe_host(info.host), info.port)
        clear_instance(state_dir, pid=info.pid)
    if probe_gembridge(host, port) is not None:
        return InstanceInfo(None, probe_host(host), port)
    return None


def wait_until(predicate: Callable[[], bool], timeout_s: float, interval_s: float = 0.25) -> bool:
    deadline = time.monotonic() + timeout_s
    while True:
        if predicate():
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(interval_s)


def wait_for_health(host: str, port: int, timeout_s: float = 25.0) -> bool:
    return wait_until(lambda: probe_gembridge(host, port, 1.0) is not None, timeout_s, 0.4)


def clean_child_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    """Prepare child environment stripped of PyInstaller _MEIPASS2 and stale GEMBRIDGE_PORT."""
    env = dict(os.environ if base_env is None else base_env)
    env["PYTHONUTF8"] = "1"
    env["PYTHONUNBUFFERED"] = "1"
    env.pop("_MEIPASS2", None)
    env.pop("GEMBRIDGE_PORT", None)
    return env


def spawn_detached(
    argv: list[str], *, log_path: Path, cwd: Path | None = None
) -> subprocess.Popen[bytes]:
    """Start a background process with no console window, logging to a rotating-by-size file."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if log_path.is_file() and log_path.stat().st_size > LOG_MAX_BYTES:
        with contextlib.suppress(OSError):
            log_path.unlink(missing_ok=True)
    env = clean_child_env()
    resolved_cwd = cwd if (cwd is not None and cwd.is_dir()) else paths.project_root()
    cwd_str = str(resolved_cwd) if resolved_cwd.is_dir() else None
    kwargs: dict[str, Any] = {"close_fds": True, "cwd": cwd_str, "env": env}
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
            subprocess, "CREATE_NEW_PROCESS_GROUP", 0
        )
    else:
        kwargs["start_new_session"] = True
    target_log = log_path
    try:
        log_fh = target_log.open("ab")
    except OSError:
        target_log = log_path.with_name(f"{log_path.stem}.{int(time.time())}{log_path.suffix}")
        log_fh = target_log.open("ab")
    with log_fh as log:
        return subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            **kwargs,
        )


def serve_argv(
    *,
    workspace: Path | None = None,
    host: str | None = None,
    tray: bool = True,
    open_browser: bool = False,
    wait_for_exit: int | None = None,
    frozen: bool | None = None,
) -> list[str]:
    is_frozen = bool(getattr(sys, "frozen", False)) if frozen is None else bool(frozen)
    if is_frozen:
        argv = [sys.executable, "serve"]
    else:
        argv = [sys.executable, "-m", "gembridge.cli", "serve"]
    if workspace is not None:
        argv += ["--workspace", str(workspace)]
    if host:
        argv += ["--host", host]
    if tray:
        argv.append("--tray")
    if open_browser:
        argv.append("--open-browser")
    if wait_for_exit:
        argv += ["--wait-for-exit", str(wait_for_exit)]
    return argv


def desktop_argv(
    *,
    workspace: Path | None = None,
    host: str | None = None,
    tray: bool = True,
    minimized: bool = False,
    wait_for_exit: int | None = None,
    frozen: bool | None = None,
) -> list[str]:
    is_frozen = bool(getattr(sys, "frozen", False)) if frozen is None else bool(frozen)
    if is_frozen:
        argv = [sys.executable]
    else:
        py = sys.executable
        pyw = Path(py).with_name("pythonw.exe")
        exe = str(pyw) if os.name == "nt" and pyw.is_file() else py
        argv = [exe, "-m", "gembridge.desktop"]
    if wait_for_exit:
        argv += ["--wait-for-exit", str(wait_for_exit)]
    if workspace is not None:
        argv += ["--workspace", str(workspace)]
    if host:
        argv += ["--host", host]
    if not tray:
        argv.append("--no-tray")
    if minimized:
        argv.append("--minimized")
    return argv


def preferred_background_argv(
    *,
    workspace: Path | None = None,
    host: str | None = None,
    tray: bool = True,
    minimized: bool = True,
    open_browser: bool = False,
    wait_for_exit: int | None = None,
    frozen: bool | None = None,
) -> list[str]:
    """Prefer the native desktop+tray shell on Windows; fall back to CLI serve elsewhere."""
    if tray and can_use_desktop_shell():
        return desktop_argv(
            workspace=workspace,
            host=host,
            tray=True,
            minimized=minimized,
            wait_for_exit=wait_for_exit,
            frozen=frozen,
        )
    return serve_argv(
        workspace=workspace,
        host=host,
        tray=bool(tray and os.name == "nt"),
        open_browser=open_browser,
        wait_for_exit=wait_for_exit,
        frozen=frozen,
    )


class ServerControl:
    """Lets the running console restart or stop its own process (used by API, tray, CLI)."""

    def __init__(
        self,
        *,
        state_dir: Path,
        host: str,
        workspace: Path | None,
        tray: bool,
        host_arg: str | None = None,
        desktop: bool = False,
        minimized: bool = False,
        enable_exit_watchdog: bool = False,
        shutdown_watchdog_s: float = 12.0,
        on_show: Callable[[], None] | None = None,
        on_shutdown: Callable[[], None] | None = None,
    ) -> None:
        self.state_dir = state_dir
        self.host = host
        self.workspace = workspace
        self.tray = tray
        self.host_arg = host_arg
        self.desktop = desktop
        self.minimized = minimized
        self.enable_exit_watchdog = enable_exit_watchdog
        self.shutdown_watchdog_s = max(1.0, float(shutdown_watchdog_s))
        self._on_show = on_show
        self._on_shutdown = on_shutdown
        self._watchdog_armed = False
        self.server: Any = None  # uvicorn.Server, attached by cmd_serve / desktop

    @property
    def log_path(self) -> Path:
        return self.state_dir / "logs" / "gembridge.log"

    def request_show(self) -> bool:
        if self._on_show is None:
            return False
        self._on_show()
        return True

    def spawn_successor(self, *, open_browser: bool = False) -> subprocess.Popen[bytes]:
        """Start the replacement process; it waits for this PID to exit before binding."""
        target_cwd = paths.project_root()
        if self.desktop:
            argv = desktop_argv(
                workspace=self.workspace,
                host=self.host_arg,
                tray=self.tray,
                minimized=bool(self.minimized and not open_browser),
                wait_for_exit=os.getpid(),
            )
            return spawn_detached(argv, log_path=self.log_path, cwd=target_cwd)
        argv = serve_argv(
            workspace=self.workspace,
            host=self.host_arg,
            tray=self.tray,
            open_browser=open_browser,
            wait_for_exit=os.getpid(),
        )
        return spawn_detached(argv, log_path=self.log_path, cwd=target_cwd)

    def _arm_exit_watchdog(self) -> None:
        if not self.enable_exit_watchdog or self._watchdog_armed:
            return
        self._watchdog_armed = True
        delay = self.shutdown_watchdog_s

        def _force_exit() -> None:
            time.sleep(delay)
            os._exit(0)

        threading.Thread(target=_force_exit, daemon=True, name="gembridge-exit-watchdog").start()

    def request_shutdown(self) -> None:
        with contextlib.suppress(Exception):
            clear_instance(self.state_dir, pid=os.getpid())
        if self._on_shutdown is not None:
            with contextlib.suppress(Exception):
                self._on_shutdown()
        if self.server is not None:
            self.server.should_exit = True
            self._arm_exit_watchdog()
