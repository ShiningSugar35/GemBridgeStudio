"""Interactive 'add Gemini account' login sessions using a visible managed browser."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from gembridge.browser.cdp_client import CDPClient, wait_for_cdp_debugger_url

logger = logging.getLogger(__name__)

OnLoginCreated = Callable[[str, Path], Awaitable[str]]


@dataclass(slots=True)
class LoginSession:
    session_id: str
    status: str = "starting"  # starting | waiting | completed | failed | closed
    profile_dir: str = ""
    cdp_port: int = 0
    email: str | None = None
    account_id: str | None = None
    error: str | None = None
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _port_free(port: int) -> bool:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def _allocate_login_port(start: int = 9420) -> int:
    port = start
    while port < 65000:
        if _port_free(port):
            return port
        port += 1
    raise RuntimeError("No free loopback CDP port available for the login browser.")


class AccountLoginManager:
    """Launch a normal visible browser per login attempt; auto-create account once email is seen."""

    def __init__(self, pool: Any, *, on_completed: OnLoginCreated, timeout_s: float = 900.0) -> None:
        self.pool = pool
        self.on_completed = on_completed
        self.timeout_s = max(30.0, float(timeout_s))
        self.sessions: dict[str, LoginSession] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}

    async def start(self) -> LoginSession:
        env_info = self.pool.resolver.resolve()
        if env_info.binary is None:
            raise RuntimeError("未找到可用浏览器（Chrome / Edge / Chromium / Brave）。")
        sid = uuid.uuid4().hex[:10]
        port = _allocate_login_port(max(9420, self.pool.base_cdp_port + 100))
        base_root = getattr(self.pool, "storage_root", None) or self.pool.resolver.select_storage_root()
        profile_dir = Path(base_root) / "profiles" / f"login-{sid}"
        state = LoginSession(
            session_id=sid, status="starting", profile_dir=str(profile_dir), cdp_port=port
        )
        self.sessions[sid] = state
        argv = [
            env_info.binary.path,
            *self.pool.resolver.build_launch_flags(
                profile_dir,
                port,
                background_anti_occlusion=False,
                start_url="https://gemini.google.com/app",
            ),
        ]
        if sys.platform == "win32":
            # Direct Popen of Chrome from a pythonw process exits immediately with code 1;
            # ShellExecute (os.startfile) reproduces a normal user browser launch reliably.
            os.startfile(env_info.binary.path, arguments=subprocess.list2cmdline(argv[1:]))
            proc = None
        else:
            proc = self.pool.isolator.launch(
                argv, visible=True, desktop_name=f"GemBridgeLogin_{sid}"
            )
        self._tasks[sid] = asyncio.create_task(self._watch(state, proc), name=f"gb-login-{sid}")
        return state

    def status(self, session_id: str) -> LoginSession | None:
        return self.sessions.get(session_id)

    @staticmethod
    def _proc_alive(proc: Any) -> bool:
        popen = getattr(proc, "popen", None)
        if popen is None:
            return True
        poll = getattr(popen, "poll", None)
        if callable(poll):
            return poll() is None
        return True

    @staticmethod
    def _cdp_reachable(port: int) -> bool:
        with socket.socket() as sock:
            sock.settimeout(0.5)
            return sock.connect_ex(("127.0.0.1", port)) == 0

    async def _watch(self, state: LoginSession, proc: Any) -> None:
        client: CDPClient | None = None
        try:
            ws_url = await wait_for_cdp_debugger_url(state.cdp_port, timeout_s=25.0)
            client = CDPClient(ws_url)
            await client.connect()
            state.status = "waiting"
            deadline = time.monotonic() + self.timeout_s
            while time.monotonic() < deadline:
                alive = self._cdp_reachable(state.cdp_port) if proc is None else self._proc_alive(proc)
                if not alive and not state.email:
                    state.status = "closed"
                    state.error = "浏览器已关闭，未完成登录"
                    return
                try:
                    sid = await client.ensure_page_session()
                    if sid is not None:
                        email = await client.detect_signed_in_email(session_id=sid)
                        if email:
                            state.email = email
                            with contextlib.suppress(Exception):
                                await client.graceful_close()
                            await asyncio.sleep(0.4)
                            account_id = await self.on_completed(email, Path(state.profile_dir))
                            state.account_id = account_id
                            state.status = "completed"
                            return
                except Exception:  # keep polling until login shows up
                    logger.debug("login poll tick failed", exc_info=True)
                await asyncio.sleep(1.0)
            state.status = "failed"
            state.error = "等待登录超时"
        except Exception as exc:  # noqa: BLE001 - surface login failures cleanly
            state.status = "failed"
            state.error = str(exc)[:200]
        finally:
            if state.status != "completed" and client is not None:
                with contextlib.suppress(Exception):
                    await client.graceful_close()
            if proc is not None:
                with contextlib.suppress(Exception):
                    self.pool.isolator.terminate(proc)
            with contextlib.suppress(Exception):
                from gembridge.browser.account_cleanup import cleanup_stale_login_profiles

                active = {
                    Path(s.profile_dir)
                    for s in self.sessions.values()
                    if s.session_id != state.session_id
                    and s.status in ("starting", "waiting")
                    and s.profile_dir
                }
                base_root = getattr(self.pool, "storage_root", None) or self.pool.resolver.select_storage_root()
                cleanup_stale_login_profiles(
                    Path(base_root),
                    active_dirs=active,
                )
