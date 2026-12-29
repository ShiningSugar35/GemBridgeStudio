"""GemBridge Studio CLI entry point (`serve`, `doctor`, `install-agent`, `status`, `wake`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import sys
import threading
import time
import webbrowser
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

from gembridge import paths, runtime
from gembridge.backends import ExecutionBackend, LocalBackend, build_backend_from_config
from gembridge.browser import BrowserEnvironmentResolver, MultiAccountWorkerPool
from gembridge.core.models import AppConfig, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.gateway.auth import DEFAULT_OAUTH_STORE_FILENAME
from gembridge.integrations import (
    export_claude_code_mcp,
    export_cursor_mcp,
    export_generic_mcp,
    install_antigravity_plugin,
)
from gembridge.tunnels import TunnelManager, detect_cloudflared_local_ports
from gembridge.ui import ConfigStore, GemBridgeTray, TrayActions, build_full_app, run_doctor_checks


def _default_state_dir() -> Path:
    return paths.state_dir()


def make_tray_visibility_callbacks(
    app: Any,
    pool: MultiAccountWorkerPool,
) -> tuple[Callable[[], bool], Callable[[], bool]]:
    """Build thread-safe (is_background_visible, toggle_visibility) callbacks for pystray."""

    def _is_visible() -> bool:
        return pool.is_background_visible()

    def _toggle() -> bool:
        target = not pool.is_background_visible()
        pool._background_visible = target
        loop = getattr(app.state, "event_loop", None)
        if loop is not None and loop.is_running():
            asyncio.run_coroutine_threadsafe(pool.set_all_visibility(target), loop)
        return target

    return _is_visible, _toggle


def resolve_listen_port(
    cfg: AppConfig,
    *,
    cli_port: int | None = None,
    env: dict[str, str] | None = None,
    detected_ports: list[int] | None = None,
) -> int:
    """Port precedence: --port > GEMBRIDGE_PORT > user-locked config > unique cloudflared > config."""
    if cli_port:
        return int(cli_port)
    raw = (env if env is not None else os.environ).get("GEMBRIDGE_PORT", "").strip()
    if raw.isdigit() and 1024 <= int(raw) <= 65535:
        return int(raw)
    if cfg.listen_port_locked:
        return cfg.listen_port
    if detected_ports is not None and len(detected_ports) == 1:
        return detected_ports[0]
    return cfg.listen_port


def _bootstrap_runtime(
    workspace: Path | None = None,
    *,
    state_dir: Path | None = None,
    port_override: int | None = None,
    detected_ports: list[int] | None = None,
) -> tuple[AppConfig, ConfigStore, GemBridgeHub, TunnelManager, MultiAccountWorkerPool]:
    sdir = state_dir or _default_state_dir()
    cfg_store = ConfigStore(sdir)
    cfg = cfg_store.ensure_auth_keys(cfg_store.load())
    if cfg.browser_storage_dir:
        os.environ["GEMBRIDGE_BROWSER_DIR"] = cfg.browser_storage_dir
    if cfg.plugin_dir:
        os.environ["GEMBRIDGE_PLUGIN_DIR"] = cfg.plugin_dir
    if detected_ports is None:
        detected_ports = detect_cloudflared_local_ports()
    effective_port = resolve_listen_port(cfg, cli_port=port_override, detected_ports=detected_ports)
    if effective_port != cfg.listen_port:
        cfg.listen_port = effective_port
        cfg_store.save(cfg)
    ws_dir = (workspace or Path.cwd()).resolve()

    backends: dict[str, ExecutionBackend] = {}
    for bcfg in cfg.backends:
        try:
            backends[bcfg.backend_id] = build_backend_from_config(bcfg)
        except ValueError:
            continue
    if cfg.default_backend_id not in backends:
        from gembridge.backends.local import full_access_workspace_roots

        default_roots = (
            [WorkspaceRoot(root_id="main", path=str(ws_dir), is_primary=True)]
            if workspace is not None
            else full_access_workspace_roots()
        )
        backends[cfg.default_backend_id] = LocalBackend(
            default_roots,
            permission_mode=cfg.permission_mode,
            output_max_bytes=cfg.output_max_bytes,
        )

    auth = CapabilityAuth(
        hub_key=cfg.hub_key,
        worker_keys=dict(cfg.worker_keys),
        store_path=sdir / DEFAULT_OAUTH_STORE_FILENAME,
    )
    hub = GemBridgeHub(
        backends,
        default_backend_id=cfg.default_backend_id,
        permission_mode=cfg.permission_mode,
        auth=auth,
        state_dir=sdir,
        cas_max_bytes=cfg.cas_max_bytes,
        output_max_bytes=cfg.output_max_bytes,
        server_name=cfg.app_name,
    )
    resolver = BrowserEnvironmentResolver()
    pool = MultiAccountWorkerPool(
        resolver=resolver,
        idle_hibernate_s=cfg.idle_hibernate_s,
        app_names=[cfg.app_name],
        unlock_single_project_session_limit=cfg.unlock_single_project_session_limit,
        max_concurrent_tabs_per_account=cfg.max_concurrent_tabs_per_account,
        auto_delete_task_chats=cfg.auto_delete_task_chats,
    )
    for acct in cfg.accounts:
        pool.register_account(acct)
        hub.auth.ensure_worker_key(acct.account_id)
    from gembridge.browser.account_cleanup import (
        cleanup_stale_login_profiles,
        prune_placeholder_accounts,
    )

    prune_placeholder_accounts(pool, cfg, hub, cfg_store)
    with contextlib.suppress(Exception):
        cleanup_stale_login_profiles(resolver.select_storage_root())
    tunnel_mgr = TunnelManager(
        f"http://{cfg.listen_host}:{cfg.listen_port}",
        config=cfg.tunnel,
    )
    return cfg, cfg_store, hub, tunnel_mgr, pool


def _probe_hub(host: str, port: int, timeout_s: float = 2.0) -> dict | None:
    try:
        with httpx.Client(timeout=timeout_s, trust_env=False) as client:
            resp = client.get(f"http://{host}:{port}/health")
            if resp.status_code == 200:
                return resp.json()
    except httpx.HTTPError:
        return None
    return None


def cmd_status(args: argparse.Namespace) -> int:
    cfg = ConfigStore(_default_state_dir()).load()
    host = args.host or cfg.listen_host
    port = args.port or cfg.listen_port
    health = _probe_hub(host, port)
    if health is None:
        print(f"GemBridge is not running on http://{host}:{port}")
        return 1
    print(f"GemBridge OK (v{health.get('version')}) at http://{host}:{port}")
    print(f"  workspaces: {', '.join(health.get('workspaces') or [])}")
    print(f"  pending_tasks: {health.get('pending_tasks', 0)}")
    print(f"  active_missions: {health.get('active_missions', 0)}")
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    ws = Path(args.workspace) if args.workspace else None
    cfg, _, hub, tunnel_mgr, pool = _bootstrap_runtime(ws)
    checks = run_doctor_checks(hub, config=cfg, tunnel_manager=tunnel_mgr, worker_pool=pool)
    has_error = False
    for c in checks:
        tag = {"ok": "[OK]  ", "warn": "[WARN]", "error": "[ERR] "}.get(c["status"], "[?]")
        print(f"{tag} {c['title']}: {c['detail']}")
        if c["status"] == "error":
            has_error = True
    return 1 if has_error else 0


def cmd_install_agent(args: argparse.Namespace) -> int:
    cfg_store = ConfigStore(_default_state_dir())
    cfg = cfg_store.ensure_auth_keys(cfg_store.load())
    hub_url = args.hub_url or f"http://{cfg.listen_host}:{cfg.listen_port}"
    hub_key = args.hub_key or cfg.hub_key or ""
    target = args.target
    if target == "antigravity":
        target_plugin_dir = Path(cfg.plugin_dir) if cfg.plugin_dir else paths.plugin_dir()
        rep = install_antigravity_plugin(
            hub_url=hub_url, hub_key=hub_key, plugin_dir=target_plugin_dir
        )
        print(f"Installed Antigravity plugin at {rep.plugin_dir}")
        return 0
    if not args.project_dir:
        print("--project-dir is required for cursor/claude/custom targets", file=sys.stderr)
        return 2
    if target == "cursor":
        p = export_cursor_mcp(args.project_dir, hub_url=hub_url, hub_key=hub_key)
    elif target == "claude":
        p = export_claude_code_mcp(args.project_dir, hub_url=hub_url, hub_key=hub_key)
    else:
        p = export_generic_mcp(args.project_dir, hub_url=hub_url, hub_key=hub_key)
    print(f"Exported {target} MCP config to {p}")
    return 0


def cmd_wake(args: argparse.Namespace) -> int:
    state_dir = _default_state_dir()
    cfg = ConfigStore(state_dir).load()
    if runtime.find_running_instance(state_dir, cfg.listen_host, cfg.listen_port) is not None:
        if not args.silent:
            print("GemBridge already running.")
        return 0
    runtime.spawn_detached(
        runtime.preferred_background_argv(tray=True, minimized=True),
        log_path=state_dir / "logs" / "gembridge.log",
        cwd=paths.project_root(),
    )
    if not args.silent:
        print("GemBridge wake requested.")
    return 0


def _effective_endpoint(
    state_dir: Path, *, cli_port: int | None = None, cli_host: str | None = None
) -> tuple[AppConfig, str, int]:
    cfg = ConfigStore(state_dir).load()
    port = resolve_listen_port(
        cfg,
        cli_port=cli_port,
        detected_ports=detect_cloudflared_local_ports(),
    )
    return cfg, (cli_host or cfg.listen_host), port


def _open_console(url: str) -> None:
    try:
        webbrowser.open(url)
    except webbrowser.Error:
        print(f"请手动在浏览器打开：{url}")


def _port_conflict_message(port: int) -> str:
    return (
        f"端口 {port} 已被其他程序占用（不是 GemBridge）。\n"
        "解决方法：关闭占用该端口的程序，或换一个端口启动，例如：\n"
        "  .venv\\Scripts\\python.exe -m gembridge.cli serve --port 18766\n"
        "（之后也可在控制台第 2 步保存『本机监听端口』后点『重启 GemBridge』）。"
    )


def _report_running(info: runtime.InstanceInfo, *, configured_port: int) -> None:
    print(f"GemBridge 已在运行：{info.url}")
    if info.port != configured_port:
        print(
            f"提示：当前配置的端口是 {configured_port}，但运行中的实例仍在 {info.port}。"
            "在控制台点『重启 GemBridge』即可切换到新端口。"
        )


def cmd_launch(args: argparse.Namespace) -> int:
    """Double-click entry: open the console if running, otherwise start it in the background."""
    state_dir = _default_state_dir()
    _cfg, host, port = _effective_endpoint(state_dir, cli_host=args.host)
    existing = runtime.find_running_instance(state_dir, host, port)
    if existing is not None:
        _report_running(existing, configured_port=port)
        try:
            shown = _post_local(existing.host, existing.port, "/api/system/show")
            if bool(shown.get("shown")):
                return 0
        except (httpx.HTTPError, ValueError):
            pass
        _open_console(existing.url)
        return 0
    if runtime.port_in_use(host, port):
        print(_port_conflict_message(port), file=sys.stderr)
        return 1
    log_path = state_dir / "logs" / "gembridge.log"
    print(f"正在启动 GemBridge（端口 {port}）…")
    runtime.spawn_detached(
        runtime.serve_argv(host=args.host, tray=not args.no_tray),
        log_path=log_path,
        cwd=paths.project_root(),
    )
    if not runtime.wait_for_health(host, port, timeout_s=args.timeout):
        print(f"启动超时，未检测到服务。请查看日志：{log_path}", file=sys.stderr)
        return 1
    url = f"http://{runtime.probe_host(host)}:{port}/"
    print(f"已启动，控制台：{url}")
    _open_console(url)
    return 0


def _post_local(host: str, port: int, path: str, payload: dict | None = None) -> dict:
    with httpx.Client(timeout=5.0, trust_env=False) as client:
        resp = client.post(f"http://{runtime.probe_host(host)}:{port}{path}", json=payload or {})
        resp.raise_for_status()
        data = resp.json()
    return data if isinstance(data, dict) else {}


def cmd_restart(args: argparse.Namespace) -> int:
    """Restart a running console (picking up a changed port); start it if not running."""
    state_dir = _default_state_dir()
    _, host, port = _effective_endpoint(state_dir, cli_host=args.host)
    existing = runtime.find_running_instance(state_dir, host, port)
    if existing is None:
        print("GemBridge 当前未运行，直接启动。")
        return cmd_launch(
            argparse.Namespace(host=args.host, no_tray=args.no_tray, timeout=args.timeout)
        )
    print(f"正在重启 GemBridge（当前 {existing.url}）…")
    try:
        result = _post_local(
            existing.host, existing.port, "/api/system/restart", {"open_browser": True}
        )
    except (httpx.HTTPError, ValueError) as exc:
        print(f"重启请求失败：{exc}", file=sys.stderr)
        return 1
    new_url = str(result.get("url") or existing.url)
    new_port = int(new_url.rstrip("/").rsplit(":", 1)[-1])
    runtime.wait_until(
        lambda: not runtime.pid_alive(existing.pid) if existing.pid else True, 20.0
    )
    time.sleep(0.5)
    if not runtime.wait_for_health(host, new_port, timeout_s=args.timeout):
        print("重启后未检测到服务，请查看日志或重新双击启动脚本。", file=sys.stderr)
        return 1
    print(f"重启完成：{new_url}")
    return 0


def cmd_stop(args: argparse.Namespace) -> int:
    state_dir = _default_state_dir()
    _, host, port = _effective_endpoint(state_dir, cli_host=args.host)
    existing = runtime.find_running_instance(state_dir, host, port)
    if existing is None:
        print("GemBridge 当前未运行。")
        return 0
    try:
        _post_local(existing.host, existing.port, "/api/system/shutdown")
    except (httpx.HTTPError, ValueError) as exc:
        print(f"退出请求失败：{exc}", file=sys.stderr)
        return 1
    stopped = runtime.wait_until(
        lambda: runtime.probe_gembridge(existing.host, existing.port, 0.5) is None, 20.0
    )
    print("GemBridge 已退出。" if stopped else "退出超时，请在任务管理器中结束进程。")
    return 0 if stopped else 1


def cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    ws = Path(args.workspace).resolve() if args.workspace else None
    state_dir = _default_state_dir()
    _cfg0, host, port = _effective_endpoint(state_dir, cli_port=args.port, cli_host=args.host)

    if args.wait_for_exit:
        runtime.wait_until(lambda: not runtime.pid_alive(args.wait_for_exit), 45.0)
        runtime.wait_until(lambda: not runtime.port_in_use(host, port), 20.0)

    existing = runtime.find_running_instance(state_dir, host, port)
    if existing is not None:
        _report_running(existing, configured_port=port)
        if args.open_browser:
            _open_console(existing.url)
        return 0
    if runtime.port_in_use(host, port):
        print(_port_conflict_message(port), file=sys.stderr)
        return 1

    cfg, cfg_store, hub, tunnel_mgr, pool = _bootstrap_runtime(
        Path(args.workspace) if args.workspace else None,
        state_dir=state_dir,
        port_override=args.port,
    )
    port = cfg.listen_port
    app = build_full_app(
        hub,
        config_store=cfg_store,
        tunnel_manager=tunnel_mgr,
        worker_pool=pool,
    )
    console_url = f"http://{runtime.probe_host(host)}:{port}/"
    server = uvicorn.Server(
        uvicorn.Config(app, host=host, port=port, log_level="info", timeout_graceful_shutdown=5)
    )
    use_tray = bool(args.tray and sys.platform == "win32")
    tray_holder: dict[str, GemBridgeTray | None] = {"tray": None}

    def _on_shutdown() -> None:
        mark = getattr(app.state, "mark_shutting_down", None)
        if callable(mark):
            mark()
        t_obj = tray_holder["tray"]
        if t_obj is not None:
            with contextlib.suppress(Exception):
                t_obj.stop()

    control = runtime.ServerControl(
        state_dir=state_dir,
        host=host,
        workspace=ws,
        tray=use_tray,
        host_arg=args.host,
        enable_exit_watchdog=True,
        on_shutdown=_on_shutdown,
    )
    control.server = server
    app.state.control = control
    print(f"GemBridge 正在监听 {console_url}（控制台仅限本机访问）")

    if args.open_browser:

        def _open_when_ready() -> None:
            if runtime.wait_until(lambda: bool(server.started), 25.0, 0.2):
                _open_console(console_url)

        threading.Thread(target=_open_when_ready, daemon=True).start()

    def _tray_restart() -> None:
        mark = getattr(app.state, "mark_shutting_down", None)
        if callable(mark):
            mark()
        control.spawn_successor(open_browser=True)
        control.request_shutdown()

    runtime.write_instance(state_dir, pid=os.getpid(), host=runtime.probe_host(host), port=port)
    try:
        if use_tray:
            is_vis, toggle_vis = make_tray_visibility_callbacks(app, pool)
            tray = GemBridgeTray(
                TrayActions(
                    console_url=console_url,
                    hub_url_provider=lambda: f"{console_url.rstrip('/')}/mcp/hub/{hub.auth.hub_key}",
                    starter_prompt_provider=lambda: (
                        f"@{cfg.app_name} 先用 list_workspaces 确认连接，再帮我检查当前项目结构与待办事项。"
                    ),
                    toggle_visibility=toggle_vis,
                    is_background_visible=is_vis,
                    graceful_quit=control.request_shutdown,
                    restart=_tray_restart,
                )
            )
            tray_holder["tray"] = tray

            def _run_server() -> None:
                try:
                    server.run()
                except SystemExit:
                    pass
                finally:
                    tray.stop()

            srv_thread = threading.Thread(target=_run_server, daemon=True)
            srv_thread.start()
            if not tray.run_blocking():
                srv_thread.join()
            else:
                control.request_shutdown()
                srv_thread.join(timeout=10.0)
        else:
            try:
                server.run()
            except SystemExit:
                pass
    finally:
        runtime.clear_instance(state_dir, pid=os.getpid())
    return 0 if server.started or server.should_exit else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="gembridge", description="GemBridge Studio CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="Start the local GemBridge Studio gateway & console.")
    p_serve.add_argument("--workspace", help="Primary workspace root directory.")
    p_serve.add_argument("--host", help="Bind host (default 127.0.0.1).")
    p_serve.add_argument("--port", type=int, help="Bind port (default 18765).")
    p_serve.add_argument("--open-browser", action="store_true", help="Open Web Console on startup.")
    p_serve.add_argument("--tray", action="store_true", help="Show Windows system tray icon.")
    p_serve.add_argument("--wait-for-exit", type=int, help=argparse.SUPPRESS)

    p_launch = sub.add_parser(
        "launch", help="Open the console (start GemBridge in the background first if needed)."
    )
    p_launch.add_argument("--host", help="Bind host override.")
    p_launch.add_argument("--no-tray", action="store_true", help="Do not show the tray icon.")
    p_launch.add_argument("--timeout", type=float, default=25.0, help="Startup wait seconds.")

    p_restart = sub.add_parser("restart", help="Restart GemBridge (applies a changed port).")
    p_restart.add_argument("--host", help="Bind host override.")
    p_restart.add_argument("--no-tray", action="store_true", help="Do not show the tray icon.")
    p_restart.add_argument("--timeout", type=float, default=30.0, help="Restart wait seconds.")

    p_stop = sub.add_parser("stop", help="Stop the running GemBridge instance.")
    p_stop.add_argument("--host", help="Gateway host.")

    p_doc = sub.add_parser("doctor", help="Run the 10-item plain-language self-healing Doctor.")
    p_doc.add_argument("--workspace", help="Workspace root directory to inspect.")

    p_inst = sub.add_parser("install-agent", help="Install Antigravity plugin or export MCP JSON.")
    p_inst.add_argument(
        "--target",
        choices=["antigravity", "cursor", "claude", "custom"],
        default="antigravity",
    )
    p_inst.add_argument("--project-dir", help="Target directory for cursor/claude/custom.")
    p_inst.add_argument("--hub-url", help="Override local GemBridge Hub URL.")
    p_inst.add_argument("--hub-key", default="", help="Optional hub capability key.")

    p_status = sub.add_parser("status", help="Check running GemBridge gateway health.")
    p_status.add_argument("--host", help="Gateway host.")
    p_status.add_argument("--port", type=int, help="Gateway port.")

    p_wake = sub.add_parser("wake", help="Silently start GemBridge if not already running.")
    p_wake.add_argument("--silent", action="store_true", help="Suppress stdout.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "serve":
        return cmd_serve(args)
    if args.command == "launch":
        return cmd_launch(args)
    if args.command == "restart":
        return cmd_restart(args)
    if args.command == "stop":
        return cmd_stop(args)
    if args.command == "doctor":
        return cmd_doctor(args)
    if args.command == "install-agent":
        return cmd_install_agent(args)
    if args.command == "status":
        return cmd_status(args)
    if args.command == "wake":
        return cmd_wake(args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
