"""Single-instance management: detect a running GemBridge, spawn detached, restart cleanly."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

INSTANCE_FILE = "instance.json"
LOG_MAX_BYTES = 2 * 1024 * 1024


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
    """Return /health JSON only if the listener is really GemBridge (not another program)."""
    try:
        with httpx.Client(timeout=timeout_s, trust_env=False) as client:
            resp = client.get(f"http://{probe_host(host)}:{port}/health")
        if resp.status_code != 200:
            return None
        data = resp.json()
    except (httpx.HTTPError, ValueError):
        return None
    return data if isinstance(data, dict) and data.get("service") == "gembridge" else None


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
        clear_instance(state_dir, pid=info.pid)  # stale file from a crashed run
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


def spawn_detached(argv: list[str], *, log_path: Path, cwd: Path | None = None) -> subprocess.Popen[bytes]:
    """Start a background process with no console window, logging to a rotating-by-size file."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if log_path.is_file() and log_path.stat().st_size > LOG_MAX_BYTES:
        log_path.unlink(missing_ok=True)
    env = dict(os.environ)
    env["PYTHONUTF8"] = "1"
    env["PYTHONUNBUFFERED"] = "1"
    kwargs: dict[str, Any] = {"close_fds": True, "cwd": str(cwd) if cwd else None, "env": env}
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
            subprocess, "CREATE_NEW_PROCESS_GROUP", 0
        )
    else:
        kwargs["start_new_session"] = True
    with log_path.open("ab") as log:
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
) -> list[str]:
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
        on_show: Callable[[], None] | None = None,
    ) -> None:
        self.state_dir = state_dir
        self.host = host
        self.workspace = workspace
        self.tray = tray
        self.host_arg = host_arg
        self.desktop = desktop
        self._on_show = on_show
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
        if self.desktop:
            py = sys.executable
            pyw = Path(py).with_name("pythonw.exe")
            exe = str(pyw) if os.name == "nt" and pyw.is_file() else py
            argv = [
                exe,
                "-m",
                "gembridge.desktop",
                "--wait-for-exit",
                str(os.getpid()),
            ]
            if self.workspace is not None:
                argv[4:4] = ["--workspace", str(self.workspace)]
            if self.host_arg:
                argv += ["--host", self.host_arg]
            return spawn_detached(argv, log_path=self.log_path, cwd=self.workspace)
        argv = serve_argv(
            workspace=self.workspace,
            host=self.host_arg,
            tray=self.tray,
            open_browser=open_browser,
            wait_for_exit=os.getpid(),
        )
        return spawn_detached(argv, log_path=self.log_path, cwd=self.workspace)

    def request_shutdown(self) -> None:
        if self.server is not None:
            self.server.should_exit = True
