"""Tests for single-instance launch, friendly re-launch, and in-console restart."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any, Self

import httpx
import pytest
import uvicorn
from fastapi import FastAPI

from gembridge import cli, runtime
from gembridge.backends import LocalBackend
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.core import AppConfig, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.ui import ConfigStore, build_full_app


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _FakeGemBridge:
    """A real uvicorn listener that answers /health like GemBridge does."""

    def __init__(self, port: int, *, service: str | None = "gembridge") -> None:
        app = FastAPI()

        @app.get("/health")
        async def health() -> dict[str, Any]:
            return {"status": "ok", "service": service, "version": "t"} if service else {"hello": 1}

        self.port = port
        self.server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        )
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def __enter__(self) -> Self:
        self.thread.start()
        assert runtime.wait_until(lambda: bool(self.server.started), 10.0, 0.05)
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)


@pytest.fixture
def state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    sdir = tmp_path / "state"
    sdir.mkdir()
    monkeypatch.setattr(cli, "_default_state_dir", lambda: sdir)
    monkeypatch.setattr(cli, "detect_cloudflared_local_ports", lambda *a, **k: [])
    return sdir


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    urls: list[str] = []
    monkeypatch.setattr(cli.webbrowser, "open", lambda url, *a, **k: urls.append(url) or True)
    return urls


def _set_port(state: Path, port: int) -> None:
    ConfigStore(state).save(AppConfig(listen_port=port, listen_port_locked=True))


def test_serve_when_already_running_opens_console_instead_of_failing(
    state: Path, opened: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    port = _free_port()
    _set_port(state, port)
    monkeypatch.setattr(cli, "_bootstrap_runtime", lambda *a, **k: pytest.fail("must not start a 2nd instance"))
    with _FakeGemBridge(port):
        rc = cli.main(["serve", "--open-browser", "--tray"])
    assert rc == 0
    assert opened == [f"http://127.0.0.1:{port}/"]
    assert "已在运行" in capsys.readouterr().out


def test_serve_reports_foreign_process_on_port_without_traceback(
    state: Path, opened: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    port = _free_port()
    _set_port(state, port)
    with _FakeGemBridge(port, service=None):
        rc = cli.main(["serve"])
    err = capsys.readouterr().err
    assert rc == 1 and str(port) in err and "占用" in err and "--port" in err
    assert not opened


def test_launch_running_opens_browser_without_spawning(
    state: Path, opened: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    port = _free_port()
    _set_port(state, port)
    monkeypatch.setattr(runtime, "spawn_detached", lambda *a, **k: pytest.fail("no spawn expected"))
    with _FakeGemBridge(port):
        assert cli.main(["launch"]) == 0
    assert opened == [f"http://127.0.0.1:{port}/"]


def test_launch_starts_in_background_then_opens_browser(
    state: Path, opened: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    port = _free_port()
    _set_port(state, port)
    started: dict[str, Any] = {}
    fake = _FakeGemBridge(port)

    def fake_spawn(argv: list[str], *, log_path: Path, cwd: Path | None = None) -> None:
        started["argv"], started["log"] = argv, log_path
        fake.thread.start()

    monkeypatch.setattr(runtime, "spawn_detached", fake_spawn)
    try:
        assert cli.main(["launch", "--timeout", "10"]) == 0
    finally:
        fake.server.should_exit = True
        fake.thread.join(timeout=10)
    assert opened == [f"http://127.0.0.1:{port}/"]
    assert "serve" in started["argv"] and "--tray" in started["argv"]
    assert started["log"] == state / "logs" / "gembridge.log"


def test_instance_file_wins_when_port_changed_and_stale_file_is_ignored(
    state: Path, opened: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    old_port, new_port = _free_port(), _free_port()
    _set_port(state, new_port)  # user changed the port but has not restarted yet
    with _FakeGemBridge(old_port):
        runtime.write_instance(state, pid=os.getpid(), host="127.0.0.1", port=old_port)
        assert runtime.pid_alive(os.getpid())
        assert cli.main(["launch"]) == 0
        out = capsys.readouterr().out
        assert opened == [f"http://127.0.0.1:{old_port}/"]
        assert str(new_port) in out and "重启" in out

    # Stale file (dead pid / nothing listening) is cleaned up and ignored.
    runtime.write_instance(state, pid=2**22 + 12345, host="127.0.0.1", port=old_port)
    assert runtime.find_running_instance(state, "127.0.0.1", new_port) is None
    assert runtime.read_instance(state) is None


def test_server_control_spawns_successor_that_waits_for_this_pid(
    state: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        runtime, "spawn_detached", lambda argv, *, log_path, cwd=None: captured.update(argv=argv, log=log_path)
    )

    class _Srv:
        should_exit = False

    control = runtime.ServerControl(state_dir=state, host="127.0.0.1", workspace=tmp_path, tray=True)
    control.server = _Srv()
    control.spawn_successor(open_browser=True)
    argv = captured["argv"]
    assert argv[1:4] == ["-m", "gembridge.cli", "serve"]
    assert argv[argv.index("--wait-for-exit") + 1] == str(os.getpid())
    assert "--tray" in argv and "--open-browser" in argv and "--port" not in argv
    control.request_shutdown()
    assert control.server.should_exit is True


async def test_restart_api_is_local_csrf_protected_and_returns_new_port(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="w", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")
    store = ConfigStore(tmp_path / "st")
    store.save(AppConfig(hub_key="k"))
    app = build_full_app(
        hub,
        config_store=store,
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )

    calls: list[str] = []

    class _Control:
        def spawn_successor(self, *, open_browser: bool = False) -> None:
            calls.append(f"spawn:{open_browser}")

        def request_shutdown(self) -> None:
            calls.append("shutdown")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as client:
        # Embedded mode (no control) -> clear 503 message instead of a crash.
        assert (await client.post("/api/system/restart", json={})).status_code == 503
        assert (await client.get("/api/overview")).json()["can_restart"] is False

        app.state.control = _Control()
        assert (await client.get("/api/overview")).json()["can_restart"] is True
        await client.post("/api/config/listen", json={"port": 8786})
        res = await client.post("/api/system/restart", json={"open_browser": True})
        assert res.status_code == 200
        assert res.json()["url"] == "http://127.0.0.1:8786/" and res.json()["from_port"] == 18765
        assert calls[0] == "spawn:True"
        await asyncio.sleep(0.7)
        assert calls[-1] == "shutdown"

        # Same-origin browser calls are fine; cross-site pages must not be able to restart us.
        ok = await client.post("/api/system/restart", json={}, headers={"Origin": "http://127.0.0.1:18765"})
        assert ok.status_code == 200
        evil = await client.post("/api/system/restart", json={}, headers={"Origin": "https://evil.example"})
        assert evil.status_code == 403
        assert (
            await client.post("/api/system/shutdown", headers={"Origin": "null"})
        ).status_code == 403

    # Through the public tunnel the endpoint does not exist for outsiders.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.shiningsugar.shop"
    ) as pub:
        r = await pub.post(
            "/api/system/restart",
            json={},
            headers={"CF-Connecting-IP": "203.0.113.9", "Host": "mcp.shiningsugar.shop"},
        )
        assert r.status_code == 403
    await be.close()


def test_launcher_scripts_are_crlf_and_use_idempotent_commands() -> None:
    root = Path(__file__).resolve().parent.parent
    exe_path = root / "GemBridge.exe"
    assert exe_path.is_file() and exe_path.read_bytes().startswith(b"MZ")
    assert not (root / "启动 GemBridge.bat").exists()
    assert not (root / "重启 GemBridge.bat").exists()
    cs_src = (root / "launcher" / "GemBridgeLauncher.cs").read_text(encoding="utf-8")
    assert "gembridge.desktop" in cs_src
    assert "CreateNoWindow = true" in cs_src


async def test_desktop_show_endpoint_and_successor_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="w", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")
    store = ConfigStore(tmp_path / "st")
    store.save(AppConfig(hub_key="k"))
    app = build_full_app(
        hub,
        config_store=store,
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )

    shown = []
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        runtime, "spawn_detached", lambda argv, *, log_path, cwd=None: captured.update(argv=argv)
    )
    control = runtime.ServerControl(
        state_dir=tmp_path / "st",
        host="127.0.0.1",
        workspace=ws,
        tray=True,
        desktop=True,
        on_show=lambda: shown.append(True),
    )
    app.state.control = control
    control.spawn_successor()
    assert "gembridge.desktop" in captured["argv"]
    assert "--wait-for-exit" in captured["argv"]

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as client:
        r = await client.post("/api/system/show", json={})
        assert r.status_code == 200 and r.json()["shown"] is True
        assert shown == [True]
    await be.close()


def test_instance_file_roundtrip(tmp_path: Path) -> None:
    runtime.write_instance(tmp_path, pid=4242, host="127.0.0.1", port=9999)
    info = runtime.read_instance(tmp_path)
    assert info is not None and (info.pid, info.port) == (4242, 9999)
    runtime.clear_instance(tmp_path, pid=1)  # not ours -> keep
    assert runtime.read_instance(tmp_path) is not None
    runtime.clear_instance(tmp_path, pid=4242)
    assert runtime.read_instance(tmp_path) is None
    (tmp_path / runtime.INSTANCE_FILE).write_text(json.dumps({"bad": 1}), encoding="utf-8")
    assert runtime.read_instance(tmp_path) is None
    assert time.monotonic() > 0


def test_desktop_js_bridge_keeps_window_private_and_not_introspectable() -> None:
    import inspect

    from gembridge.desktop import DesktopJSBridge

    class _FakeWindow:
        def create_file_dialog(self, kind: object) -> list[str]:
            return ["C:/picked"]

    bridge = DesktopJSBridge()
    window = _FakeWindow()
    bridge.attach(window)
    public_members = [n for n in dir(bridge) if not n.startswith("_")]
    assert set(public_members) == {
        "attach",
        "pick_folder",
        "open_external",
        "window_minimize",
        "window_toggle_maximize",
        "window_close",
        "window_drag",
        "window_begin_resize",
        "window_resize",
    }
    # pywebview recursively walks every public attribute of js_api; none may reach the Window object.
    for name in public_members:
        assert inspect.ismethod(getattr(bridge, name))
    assert bridge._window is window
