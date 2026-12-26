"""FastAPI Web Console REST/WS API, 10-item plain-language Doctor, and lifespan wiring."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from gembridge import __version__
from gembridge import paths as gb_paths
from gembridge.backends import (
    LocalBackend,
    build_backend_from_config,
    discover_docker_containers,
    discover_wsl_distros,
    parse_ssh_config,
)
from gembridge.browser import BrowserEnvironmentResolver, MultiAccountWorkerPool
from gembridge.browser.account_lifecycle import pause_account, resume_account
from gembridge.browser.login_session import AccountLoginManager
from gembridge.browser.usage import UsageSnapshot
from gembridge.browser.usage_ops import (
    availability_status,
    connected_account_count,
    refresh_all_usage,
    slot_is_connected,
    usable_account_count,
)
from gembridge.core.models import (
    AccountSlotConfig,
    AppConfig,
    BackendConfig,
    ModelSelectionMode,
    PermissionMode,
    TunnelConfig,
)
from gembridge.core.snapshots import CASSnapshotStore
from gembridge.core.updater import AppUpdater
from gembridge.gateway.auth import generate_capability_key
from gembridge.gateway.guard import LoopbackGuardMiddleware
from gembridge.gateway.mcp_hub import GemBridgeHub, create_app
from gembridge.gateway.scheduler import BackgroundMissionScheduler
from gembridge.integrations import (
    detect_antigravity_installations,
    export_claude_code_mcp,
    export_cursor_mcp,
    export_generic_mcp,
    install_antigravity_plugin,
    uninstall_antigravity_plugin,
)
from gembridge.tunnels import (
    TunnelManager,
    get_tunnel_wizard_guides,
    resolve_tunnel_binary,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"


class PermissionUpdateRequest(BaseModel):
    mode: PermissionMode


class AccountCreateRequest(BaseModel):
    account_id: str | None = None
    label: str = ""
    cdp_port: int | None = Field(default=None, ge=1024, le=65535)


class VisibilityToggleRequest(BaseModel):
    visible: bool


class ModelModeUpdateRequest(BaseModel):
    model_mode: ModelSelectionMode
    custom_model_label: str | None = None
    custom_thinking_tier: str | None = None


class EnvironmentTestRequest(BaseModel):
    kind: str
    path: str | None = None
    host: str | None = None
    port: int = Field(default=22, ge=1, le=65535)
    username: str | None = None
    distro: str | None = None
    container: str | None = None


class IntegrationInstallRequest(BaseModel):
    target: str = "antigravity"
    project_dir: str | None = None
    filename: str = "mcp.json"


class RotateKeyRequest(BaseModel):
    account_id: str | None = None


class ListenUpdateRequest(BaseModel):
    port: int = Field(ge=1024, le=65535)


class RestartRequest(BaseModel):
    open_browser: bool = False


class ConnectGeminiRequest(BaseModel):
    target: str = "connector"


class AccountLabelRequest(BaseModel):
    label: str = Field(max_length=80)


class AccountPauseRequest(BaseModel):
    paused: bool


class PathUpdateRequest(BaseModel):
    path: str = Field(min_length=1)


class ConfigStore:
    """Persists AppConfig as ASCII-safe JSON under state_dir/config.json."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.config_path = state_dir / "config.json"
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def load(self) -> AppConfig:
        if not self.config_path.is_file():
            return AppConfig()
        try:
            raw = json.loads(self.config_path.read_text(encoding="utf-8"))
            return AppConfig.model_validate(raw)
        except (OSError, json.JSONDecodeError, ValueError):
            return AppConfig()

    def save(self, config: AppConfig) -> None:
        tmp = self.config_path.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(config.model_dump(), indent=2, ensure_ascii=True) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, self.config_path)

    def ensure_auth_keys(self, config: AppConfig) -> AppConfig:
        """Guarantee stable persisted hub_key and worker_keys across service restarts."""
        changed = False
        if not config.hub_key:
            config.hub_key = generate_capability_key()
            changed = True
        for acct in config.accounts:
            if acct.account_id not in config.worker_keys:
                config.worker_keys[acct.account_id] = generate_capability_key()
                changed = True
        if changed:
            self.save(config)
        return config


def _starter_prompt(app_name: str) -> str:
    return f"@{app_name} 先用 list_workspaces 确认连接，再帮我检查当前项目结构与待办事项。"


def _collect_snapshots(hub: GemBridgeHub, cas_max_bytes: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for bid, be in hub.backends.items():
        if not isinstance(be, LocalBackend):
            continue
        for rcfg, canon_root in be.router.roots:
            store = CASSnapshotStore(canon_root, max_bytes=cas_max_bytes)
            for manifest in reversed(store.list_manifests()):
                items.append(
                    {
                        "snapshot_id": manifest.snapshot_id,
                        "task_id": manifest.task_id,
                        "backend_id": bid,
                        "root_id": rcfg.root_id,
                        "root_path": str(canon_root),
                        "created_at": manifest.created_at,
                        "note": manifest.note,
                        "file_count": len(manifest.entries),
                    }
                )
    return items


def _redact_tunnel_config(cfg: TunnelConfig) -> dict[str, Any]:
    """Return tunnel config without exposing stored plaintext secrets over GET."""
    return {
        "mode": cfg.mode,
        "hostname": cfg.hostname,
        "has_token": bool(cfg.token or (cfg.token_env and os.environ.get(cfg.token_env))),
        "token_env": cfg.token_env,
        "ngrok_domain": cfg.ngrok_domain,
        "has_ngrok_authtoken": bool(
            cfg.ngrok_authtoken
            or (cfg.ngrok_authtoken_env and os.environ.get(cfg.ngrok_authtoken_env))
        ),
        "ngrok_authtoken_env": cfg.ngrok_authtoken_env,
        "prefer_http2": cfg.prefer_http2,
    }


async def _probe_ssh_tcp(host: str, port: int, timeout_s: float = 3.0) -> tuple[bool, str]:
    """Perform a real TCP handshake + optional SSH banner read."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=timeout_s,
        )
        banner = ""
        with contextlib.suppress(TimeoutError, OSError):
            line = await asyncio.wait_for(reader.readline(), timeout=1.0)
            banner = line.decode("utf-8", errors="replace").strip()
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        if banner.startswith("SSH-"):
            return True, f"SSH 握手可达（{banner[:48]}）"
        return True, f"TCP 端口可达（{host}:{port}）"
    except TimeoutError:
        return False, f"连接超时（{host}:{port}）"
    except OSError as exc:
        return False, f"无法连接 {host}:{port}：{exc}"


def run_doctor_checks(
    hub: GemBridgeHub,
    *,
    config: AppConfig,
    tunnel_manager: TunnelManager | None = None,
    worker_pool: MultiAccountWorkerPool | None = None,
    resolver: BrowserEnvironmentResolver | None = None,
    antigravity_home: Path | None = None,
) -> list[dict[str, Any]]:
    """Run the 10-item plain-language self-healing Doctor diagnostics."""
    res = resolver or BrowserEnvironmentResolver()
    checks: list[dict[str, Any]] = []

    # 1. Python runtime
    py_ok = sys.version_info >= (3, 11)
    checks.append(
        {
            "id": "python_env",
            "title": "Python 运行环境",
            "status": "ok" if py_ok else "error",
            "detail": f"当前 Python {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
            "fix_action": None,
        }
    )

    # 2. Local Gateway loopback
    checks.append(
        {
            "id": "gateway_loopback",
            "title": "本地 MCP 网关状态",
            "status": "ok",
            "detail": f"监听 http://{config.listen_host}:{config.listen_port}",
            "fix_action": None,
        }
    )

    # 3. Workspace roots readability/writability
    missing_roots: list[str] = []
    for be in hub.backends.values():
        if isinstance(be, LocalBackend):
            for _, canon in be.router.roots:
                if not canon.is_dir():
                    missing_roots.append(str(canon))
    checks.append(
        {
            "id": "workspace_roots",
            "title": "工作区目录可访问性",
            "status": "ok" if not missing_roots else "error",
            "detail": "全部工作区目录正常。" if not missing_roots else f"缺失目录：{', '.join(missing_roots)}",
            "fix_action": None,
        }
    )

    # 4. CAS snapshot storage
    cas_bytes = 0
    for be in hub.backends.values():
        if isinstance(be, LocalBackend):
            for _, canon in be.router.roots:
                cas_dir = canon / ".gembridge" / "cas"
                if cas_dir.is_dir():
                    cas_bytes += CASSnapshotStore(canon, max_bytes=config.cas_max_bytes).total_blob_bytes()
    cas_mb = round(cas_bytes / (1024 * 1024), 2)
    cap_mb = round(config.cas_max_bytes / (1024 * 1024), 1)
    checks.append(
        {
            "id": "cas_backup",
            "title": "CAS 增量备份容量",
            "status": "ok" if cas_bytes <= config.cas_max_bytes else "warn",
            "detail": f"已用 {cas_mb} MB / 上限 {cap_mb} MB（自动 LRU 回收）",
            "fix_action": None,
        }
    )

    # 5. Browser discovery
    browser = res.pick_best_browser()
    checks.append(
        {
            "id": "browser_binary",
            "title": "浏览器自动探测",
            "status": "ok" if browser else "warn",
            "detail": (
                f"已探测到 {browser.kind.upper()}：{browser.path}"
                if browser
                else "未找到 Chrome/Edge/Chromium/Brave，使用管道 2 时可忽略。"
            ),
            "fix_action": None,
        }
    )

    # 6. Writable profile/cache storage root
    storage_root = res.select_storage_root()
    checks.append(
        {
            "id": "profile_storage",
            "title": "浏览器配置存储目录",
            "status": "ok" if storage_root.is_dir() else "warn",
            "detail": f"当前路径：{storage_root}",
            "fix_action": "choose_browser_path",
        }
    )

    # 7. Background isolation capability
    iso_label = "Windows 原生后台隔离桌面" if sys.platform == "win32" else "Linux Xvfb 虚拟显示隔离"
    checks.append(
        {
            "id": "isolation_mode",
            "title": "后台无抢焦点隔离",
            "status": "ok",
            "detail": f"默认模式：{iso_label}",
            "fix_action": None,
        }
    )

    # 8. Tunnel binary & status
    t_mode = config.tunnel.mode
    bin_name = "ngrok" if t_mode == "ngrok" else "cloudflared"
    t_bin = resolve_tunnel_binary(bin_name)
    t_running = tunnel_manager.status().running if tunnel_manager is not None else False
    t_label = {
        "cloudflare_quick": "cloudflare 临时地址",
        "cloudflare_named": "cloudflare 固定地址",
        "ngrok": "ngrok 静态地址",
    }.get(t_mode, t_mode)
    t_detail = f"当前走：{t_label}"
    checks.append(
        {
            "id": "tunnel_status",
            "title": "公网 HTTPS 隧道",
            "status": "ok" if (t_bin or t_running) else "warn",
            "detail": t_detail,
            "fix_action": None,
        }
    )

    # 9. Multi-account Gemini worker pool (display count ignores usage by design)
    usable_now = connected_account_count(worker_pool) if worker_pool is not None else 0
    checks.append(
        {
            "id": "worker_accounts",
            "title": "Gemini 工作账号池",
            "status": "ok" if usable_now > 0 else "warn",
            "detail": f"当前可用{usable_now}个",
            "fix_action": None,
        }
    )

    # 10. Antigravity plugin integration
    plugin_override = (
        Path(config.plugin_dir)
        if config.plugin_dir
        else (None if antigravity_home is not None else gb_paths.plugin_dir())
    )
    ag_paths = detect_antigravity_installations(
        home_dir=antigravity_home, plugin_dir=plugin_override
    )
    installed = (ag_paths.plugin_dir / "plugin.json").is_file()
    checks.append(
        {
            "id": "agent_integration",
            "title": "Antigravity 插件集成",
            "status": "ok" if installed else "warn",
            "detail": (
                f"已安装原生插件：{ag_paths.plugin_dir}"
                if installed
                else f"插件目录：{ag_paths.plugin_dir}"
            ),
            "fix_action": "choose_plugin_path" if installed else "install_plugin",
        }
    )
    return checks


def attach_ui(
    app: FastAPI,
    hub: GemBridgeHub,
    *,
    config_store: ConfigStore | None = None,
    tunnel_manager: TunnelManager | None = None,
    worker_pool: MultiAccountWorkerPool | None = None,
    resolver: BrowserEnvironmentResolver | None = None,
    antigravity_home: Path | None = None,
) -> APIRouter:
    """Attach zero-Node Web Console static assets, REST API, and WS stream onto FastAPI app."""
    cfg_store = config_store
    runtime_cfg = cfg_store.load() if cfg_store is not None else AppConfig()
    if cfg_store is not None:
        if runtime_cfg.hub_key:
            hub.auth.hub_key = runtime_cfg.hub_key
        else:
            runtime_cfg.hub_key = hub.auth.hub_key
        for slot_id, wkey in runtime_cfg.worker_keys.items():
            hub.auth.worker_keys.setdefault(slot_id, wkey)
        cfg_store.save(runtime_cfg)

    res = resolver or BrowserEnvironmentResolver()
    pool = worker_pool or MultiAccountWorkerPool(resolver=res, app_names=[runtime_cfg.app_name])
    t_mgr = tunnel_manager or TunnelManager(
        f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}",
        config=runtime_cfg.tunnel,
    )

    t_mgr.instance_id_provider = lambda: hub.instance_id
    initial_port = runtime_cfg.listen_port

    if antigravity_home is None:
        plugin_target = (
            Path(runtime_cfg.plugin_dir) if runtime_cfg.plugin_dir else gb_paths.plugin_dir()
        )
        legacy_link = Path.home() / ".gemini" / "config" / "plugins" / "gembridge"
        legacy_present = legacy_link.exists() or bool(
            getattr(legacy_link, "is_junction", lambda: False)()
        )
        if (plugin_target / "plugin.json").is_file() and legacy_present:
            with contextlib.suppress(Exception):
                from gembridge.integrations.antigravity import ensure_plugin_junction

                ensure_plugin_junction(legacy_link, plugin_target)

    # Hydrate persisted usage snapshots (login state is probed live, never trusted stale).
    for acct_cfg in runtime_cfg.accounts:
        slot = pool.slots.get(acct_cfg.account_id)
        if slot is None:
            continue
        slot.config.needs_human = False
        if acct_cfg.usage:
            slot.usage = UsageSnapshot(
                current_usage=acct_cfg.usage.get("current_usage"),
                weekly_limit=acct_cfg.usage.get("weekly_limit"),
                fetched_at=acct_cfg.usage.get("fetched_at"),
                ok=bool(acct_cfg.usage.get("ok")),
                error=acct_cfg.usage.get("error"),
            )

    router = APIRouter()

    def _public_base() -> str:
        t_status = t_mgr.status()
        if t_status.public_url:
            return t_status.public_url.rstrip("/")
        tcfg = runtime_cfg.tunnel
        if tcfg.mode == "cloudflare_named" and tcfg.hostname:
            host = tcfg.hostname.removeprefix("https://").removeprefix("http://").rstrip("/")
            return f"https://{host}"
        if tcfg.mode == "ngrok" and tcfg.ngrok_domain:
            dom = tcfg.ngrok_domain.removeprefix("https://").removeprefix("http://").rstrip("/")
            return f"https://{dom}"
        return f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}"

    def _task_path(task: Any) -> str:
        be = hub.backends.get(task.backend_id or hub.default_backend_id)
        if isinstance(be, LocalBackend):
            pid = (task.project_id or "").strip()
            if pid and pid not in ("default", "."):
                with contextlib.suppress(Exception):
                    _, canon_root, target = be.router.resolve(pid)
                    return str(target if target.is_dir() else canon_root)
            return str(be.router.primary_root[1])
        return str(getattr(be, "remote_root", "") or getattr(be, "root_path", "") or task.backend_id)

    def _serialize_accounts() -> list[dict[str, Any]]:
        public_base = _public_base()
        out: list[dict[str, Any]] = []
        for s in pool.slots.values():
            wkey = hub.auth.ensure_worker_key(s.config.account_id)
            caps = s.capabilities
            email = s.config.email or (caps.account_email if caps else None)
            out.append(
                {
                    "account_id": s.config.account_id,
                    "account_name": email or s.config.label or s.config.account_id,
                    "label": s.config.label or s.config.account_id,
                    "email": email,
                    "usage": s.usage.to_dict() if s.usage is not None else None,
                    "usable": slot_is_connected(s),
                    "paused": s.paused,
                    "active_projects": hub.task_store.running_project_count(s.config.account_id),
                    "cdp_port": s.cdp_port,
                    "profile_dir": str(s.profile_dir),
                    "hibernated": s.hibernated,
                    "needs_human": s.needs_human,
                    "visible": s.visible,
                    "worker_mcp_url": f"{public_base}/mcp/worker-{s.config.account_id}/{wkey}",
                    "model_mode": s.config.model_mode,
                    "custom_model_label": s.config.custom_model_label,
                    "custom_thinking_tier": s.config.custom_thinking_tier,
                    "open_tabs": len(s.tabs),
                    "discovered_models": [
                        {"label": m.label, "thinking_tiers": m.thinking_tiers}
                        for m in (caps.models if caps else [])
                    ],
                }
            )
        return out

    def _overview_payload() -> dict[str, Any]:
        t_status = t_mgr.status()
        public_base = _public_base()
        running = hub.task_store.running_tasks()
        return {
            "app_name": runtime_cfg.app_name,
            "version": __version__,
            "permission_mode": runtime_cfg.permission_mode,
            "hub_url": f"{public_base}/mcp/hub/{hub.auth.hub_key}",
            "mcp_url": f"{public_base}/mcp",
            "direct_url": f"{public_base}/mcp/{hub.auth.hub_key}",
            "listen_port": runtime_cfg.listen_port,
            "listen_port_locked": runtime_cfg.listen_port_locked,
            "running_port": initial_port,
            "can_restart": getattr(app.state, "control", None) is not None,
            "local_url": f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}",
            "starter_prompt": _starter_prompt(runtime_cfg.app_name),
            "tunnel": {
                "mode": t_status.mode,
                "running": t_status.running,
                "public_url": t_status.public_url,
                "protocol": t_status.protocol,
                "error": t_status.error,
                "note": t_status.note,
            },
            "pipelines": {
                "host_to_gemini_active": len(running),
                "pending_tasks": hub.task_store.pending_count(),
                "accounts_online": sum(1 for s in pool.slots.values() if not s.hibernated),
                "accounts_total": len(pool.slots),
                "accounts_usable": usable_account_count(pool),
            },
            "active_tasks": [
                {
                    "task_id": t.task_id,
                    "title": t.title,
                    "path": _task_path(t),
                    "account_id": t.account_id,
                }
                for t in running
            ],
            "isolation_label": (
                "Windows 原生后台隔离桌面" if sys.platform == "win32" else "Linux Xvfb 虚拟显示隔离"
            ),
            "update": getattr(app.state, "updater", None).to_dict()
            if getattr(app.state, "updater", None) is not None
            else None,
        }

    def _save_cfg() -> None:
        if cfg_store is not None:
            runtime_cfg.hub_key = hub.auth.hub_key
            runtime_cfg.worker_keys = dict(hub.auth.worker_keys)
            cfg_store.save(runtime_cfg)

    def _sync_account_cfg(account_cfg: AccountSlotConfig) -> None:
        for idx, existing in enumerate(runtime_cfg.accounts):
            if existing.account_id == account_cfg.account_id:
                runtime_cfg.accounts[idx] = account_cfg
                _save_cfg()
                return
        runtime_cfg.accounts.append(account_cfg)
        _save_cfg()

    def _persist_account_states() -> None:
        by_id = {c.account_id: c for c in runtime_cfg.accounts}
        for slot in pool.slots.values():
            cfg = by_id.get(slot.config.account_id)
            if cfg is None:
                continue
            cfg.needs_human = False
            cfg.usage = slot.usage.to_dict() if slot.usage is not None else None
            if slot.config.email:
                cfg.email = slot.config.email
        _save_cfg()

    async def _complete_login(email: str, profile_dir: Path) -> str:
        lower = email.strip().lower()
        for s in pool.slots.values():
            if (s.config.email or "").strip().lower() == lower:
                aid = s.config.account_id
                with contextlib.suppress(Exception):
                    if not s.hibernated:
                        await pool.hibernate_slot(aid)
                s.profile_dir = profile_dir
                s.config.profile_dir = str(profile_dir)
                s.config.email = email
                s.needs_human = False
                _sync_account_cfg(s.config)
                _persist_account_states()
                return aid
        taken = set(pool.slots) | {a.account_id for a in runtime_cfg.accounts}
        idx = 1
        while f"account-{idx}" in taken:
            idx += 1
        aid = f"account-{idx}"
        target_profile = profile_dir.parent / aid
        if profile_dir != target_profile:
            with contextlib.suppress(OSError):
                if target_profile.exists():
                    shutil.rmtree(target_profile, ignore_errors=True)
                shutil.move(str(profile_dir), str(target_profile))
                profile_dir = target_profile
        cfg = AccountSlotConfig(
            account_id=aid, label=email, email=email, profile_dir=str(profile_dir)
        )
        slot = pool.register_account(cfg)
        slot.needs_human = False
        hub.auth.ensure_worker_key(aid)
        _sync_account_cfg(cfg)
        _persist_account_states()
        return aid

    login_mgr = AccountLoginManager(pool, on_completed=_complete_login)
    AppState = app.state

    def _persist_all_account_states() -> None:
        _persist_account_states()
        _save_cfg()

    AppState.persist_accounts = _persist_all_account_states

    @router.get("/")
    async def console_index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @router.get("/api/overview")
    async def api_overview() -> dict[str, Any]:
        return _overview_payload()

    @router.get("/api/update/status")
    async def api_update_status() -> dict[str, Any]:
        updater = getattr(app.state, "updater", None)
        return updater.to_dict() if updater is not None else {"state": "idle"}

    @router.post("/api/update/check")
    async def api_update_check() -> dict[str, Any]:
        updater = getattr(app.state, "updater", None)
        if updater is None:
            raise HTTPException(status_code=503, detail="更新服务未初始化")
        return (await updater.check()).to_dict()

    @router.post("/api/update/install")
    async def api_update_install() -> dict[str, Any]:
        updater = getattr(app.state, "updater", None)
        if updater is None:
            raise HTTPException(status_code=503, detail="更新服务未初始化")
        if updater.status.state not in ("available", "downloaded"):
            raise HTTPException(status_code=409, detail="当前没有可用更新")

        async def _run_install() -> None:
            try:
                await updater.install()
                control = getattr(app.state, "control", None)
                if control is not None:
                    await asyncio.sleep(0.8)
                    control.request_shutdown()
            except Exception:  # noqa: BLE001 - status already records the failure
                return

        asyncio.create_task(_run_install(), name="gembridge-update-install")
        return {"started": True}

    @router.post("/api/connect/gemini")
    async def api_connect_gemini(body: ConnectGeminiRequest) -> dict[str, Any]:
        from gembridge.browser.gemini_link import open_gemini_page

        mcp_url = f"{_public_base()}/mcp"
        if body.target == "connector":
            url = f"https://gemini.google.com/u/0/customize/connectors?mcp_url={quote(mcp_url, safe='')}"
            res = await open_gemini_page(pool, url, fill_text=mcp_url)
        elif body.target == "devmode":
            url = "https://gemini.google.com/devmode"
            res = await open_gemini_page(pool, url)
        else:
            raise HTTPException(status_code=400, detail="target must be connector or devmode")
        return {"ok": True, "url": url, **res}

    @router.post("/api/config/rotate-key")
    async def api_rotate_key(body: RotateKeyRequest) -> dict[str, Any]:
        if body.account_id:
            if body.account_id not in pool.slots:
                raise HTTPException(status_code=404, detail=f"Account not found: {body.account_id}")
            new_key = generate_capability_key()
            hub.auth.worker_keys[body.account_id] = new_key
            _save_cfg()
            return {
                "rotated": "worker",
                "account_id": body.account_id,
                "worker_mcp_url": f"{_public_base()}/mcp/worker-{body.account_id}/{new_key}",
            }
        hub.auth.hub_key = generate_capability_key()
        _save_cfg()
        _sync_plugin_mcp_config()
        return {"rotated": "hub", "hub_url": f"{_public_base()}/mcp/hub/{hub.auth.hub_key}"}

    @router.get("/api/environments")
    async def api_environments() -> dict[str, Any]:
        ssh_hosts = [
            {
                "alias": h.alias,
                "hostname": h.hostname or h.alias,
                "user": h.user or "",
                "port": h.port,
            }
            for h in parse_ssh_config()
        ]
        wsl = [
            {"name": d.name, "state": d.state, "version": d.version, "is_default": d.is_default}
            for d in await discover_wsl_distros()
        ]
        docker = [
            {"id": c.container_id, "name": c.name, "image": c.image, "status": c.status}
            for c in await discover_docker_containers()
        ]
        cfg_by_id = {b.backend_id: b for b in runtime_cfg.backends}
        registered = []
        for bid, be in hub.backends.items():
            is_default = bid == hub.default_backend_id
            roots: list[dict[str, Any]] = []
            if is_default:
                roots = []
            elif isinstance(be, LocalBackend):
                roots = [
                    {"root_id": r.root_id, "path": str(c), "read_only": r.read_only}
                    for r, c in be.router.roots
                ]
            else:
                rroot = getattr(be, "remote_root", None) or getattr(be, "root_path", "")
                if rroot:
                    roots = [{"root_id": bid, "path": str(rroot), "read_only": False}]
            bcfg = cfg_by_id.get(bid)
            registered.append(
                {
                    "backend_id": bid,
                    "label": (bcfg.label if bcfg is not None else "") or bid,
                    "kind": type(be).__name__,
                    "category": "local" if isinstance(be, LocalBackend) else "remote",
                    "full_access": bool(getattr(bcfg, "full_access", False)),
                    "roots": roots,
                    "removable": not is_default,
                    "is_default": is_default,
                }
            )
        return {
            "registered": registered,
            "ssh_discovered": ssh_hosts,
            "wsl_discovered": wsl,
            "docker_discovered": docker,
            "permission_mode": runtime_cfg.permission_mode,
            "default_backend_id": hub.default_backend_id,
        }

    def _canon_local_path(raw: str) -> str:
        p = Path(raw).expanduser()
        try:
            p = p.resolve()
        except OSError:
            p = Path(os.path.abspath(str(p)))
        return os.path.normcase(str(p))

    @router.post("/api/environments")
    async def api_add_environment(body: BackendConfig) -> dict[str, Any]:
        if body.kind == "local" and body.full_access:
            for existing in runtime_cfg.backends:
                if existing.kind == "local" and existing.full_access is True:
                    return {
                        "ok": True,
                        "backend_id": existing.backend_id,
                        "kind": "local",
                        "reused": True,
                    }
        elif body.kind == "local" and body.roots:
            wanted = {_canon_local_path(r.path) for r in body.roots if r.path}
            first_wanted = _canon_local_path(body.roots[0].path)
            for existing in runtime_cfg.backends:
                if existing.kind != "local" or existing.full_access or not existing.roots:
                    continue
                existing_paths = {_canon_local_path(r.path) for r in existing.roots if r.path}
                if first_wanted in existing_paths or (wanted and wanted == existing_paths):
                    return {
                        "ok": True,
                        "backend_id": existing.backend_id,
                        "kind": "local",
                        "reused": True,
                    }
        if not body.backend_id:
            raw = body.label or (
                body.roots[0].path if body.roots else ""
            ) or (body.ssh.host if body.ssh else "") or body.kind
            if body.full_access:
                raw = f"full-{body.kind}"
            slug = "".join(ch if ch.isalnum() else "-" for ch in str(raw)).strip("-").lower()[:24] or body.kind
            taken = set(hub.backends.keys()) | {b.backend_id for b in runtime_cfg.backends}
            candidate = f"{body.kind}-{slug}"
            idx = 2
            while candidate in taken:
                candidate = f"{body.kind}-{slug}-{idx}"
                idx += 1
            body = body.model_copy(update={"backend_id": candidate})
        try:
            backend = build_backend_from_config(body)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        old = hub.backends.get(body.backend_id)
        if old is not None:
            with contextlib.suppress(Exception):
                await old.close()
        hub.backends[body.backend_id] = backend
        replaced = False
        for idx, existing in enumerate(runtime_cfg.backends):
            if existing.backend_id == body.backend_id:
                runtime_cfg.backends[idx] = body
                replaced = True
                break
        if not replaced:
            runtime_cfg.backends.append(body)
        _save_cfg()
        return {"ok": True, "backend_id": body.backend_id, "kind": body.kind}

    @router.delete("/api/environments/{backend_id}")
    async def api_remove_environment(backend_id: str) -> dict[str, Any]:
        if backend_id == hub.default_backend_id:
            raise HTTPException(status_code=400, detail="不能移除默认后端。")
        be = hub.backends.pop(backend_id, None)
        if be is not None:
            with contextlib.suppress(Exception):
                await be.close()
        runtime_cfg.backends = [b for b in runtime_cfg.backends if b.backend_id != backend_id]
        _save_cfg()
        return {"removed": backend_id, "existed": be is not None}

    @router.post("/api/environments/test")
    async def api_test_environment(body: EnvironmentTestRequest) -> dict[str, Any]:
        if body.kind == "local":
            target = Path(body.path or ".")
            exists = target.is_dir()
            return {"ok": exists, "detail": "目录可访问" if exists else f"目录不存在：{target}"}
        if body.kind == "ssh":
            if not body.host:
                return {"ok": False, "detail": "请填写主机地址"}
            ok, detail = await _probe_ssh_tcp(body.host, body.port)
            return {"ok": ok, "detail": detail}
        if body.kind == "wsl":
            if not body.distro:
                return {"ok": False, "detail": "请选择 WSL 发行版"}
            distros = await discover_wsl_distros()
            found = any(d.name == body.distro for d in distros)
            return {
                "ok": found,
                "detail": f"WSL 发行版 {body.distro} 可用" if found else f"未发现 WSL 发行版：{body.distro}",
            }
        if body.kind == "docker":
            if not body.container:
                return {"ok": False, "detail": "请选择运行中的容器"}
            containers = await discover_docker_containers()
            found = any(c.name == body.container or c.container_id == body.container for c in containers)
            return {
                "ok": found,
                "detail": f"容器 {body.container} 运行中" if found else f"未发现运行中容器：{body.container}",
            }
        raise HTTPException(status_code=400, detail=f"Unsupported environment kind: {body.kind}")

    @router.post("/api/config/permission")
    async def api_set_permission(body: PermissionUpdateRequest) -> dict[str, Any]:
        runtime_cfg.permission_mode = body.mode
        for be in hub.backends.values():
            if hasattr(be, "policy"):
                be.policy.mode = body.mode
        _save_cfg()
        return {"permission_mode": runtime_cfg.permission_mode}

    @router.post("/api/config/listen")
    async def api_set_listen_port(body: ListenUpdateRequest) -> dict[str, Any]:
        """Persist the gateway port (e.g. 8786 for an existing system cloudflared); needs restart."""
        runtime_cfg.listen_port = body.port
        runtime_cfg.listen_port_locked = True
        _save_cfg()
        _sync_plugin_mcp_config()
        return {
            "listen_port": body.port,
            "running_port": initial_port,
            "restart_required": body.port != initial_port,
            "can_restart": getattr(app.state, "control", None) is not None,
        }

    def _next_console_url() -> str:
        host = runtime_cfg.listen_host
        if host in ("", "0.0.0.0", "::"):
            host = "127.0.0.1"
        return f"http://{host}:{runtime_cfg.listen_port}/"

    @router.post("/api/system/restart")
    async def api_system_restart(body: RestartRequest) -> dict[str, Any]:
        """Restart this process so a changed port (or any config) takes effect."""
        control = getattr(app.state, "control", None)
        if control is None:
            raise HTTPException(
                status_code=503,
                detail="当前运行方式不支持在线重启，请关闭后重新双击『启动 GemBridge.bat』。",
            )
        try:
            control.spawn_successor(open_browser=body.open_browser)
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"无法启动新进程：{exc}") from exc
        # Let this response flush before the old process starts shutting down.
        asyncio.get_running_loop().call_later(0.4, control.request_shutdown)
        return {"restarting": True, "url": _next_console_url(), "from_port": initial_port}

    @router.post("/api/system/show")
    async def api_system_show() -> dict[str, Any]:
        """Bring an existing native desktop window to the foreground."""
        control = getattr(app.state, "control", None)
        if control is not None and control.request_show():
            return {"shown": True}
        return {"shown": False}

    @router.post("/api/system/shutdown")
    async def api_system_shutdown() -> dict[str, Any]:
        control = getattr(app.state, "control", None)
        if control is None:
            raise HTTPException(status_code=503, detail="当前运行方式不支持在线退出。")
        asyncio.get_running_loop().call_later(0.4, control.request_shutdown)
        return {"shutting_down": True}

    @router.get("/api/tunnel/status")
    async def api_tunnel_status() -> dict[str, Any]:
        st = t_mgr.status()
        return {
            "mode": st.mode,
            "running": st.running,
            "public_url": st.public_url,
            "protocol": st.protocol,
            "error": st.error,
            "note": st.note,
            "config": _redact_tunnel_config(runtime_cfg.tunnel),
        }

    @router.get("/api/tunnel/guides")
    async def api_tunnel_guides() -> dict[str, Any]:
        return {"guides": get_tunnel_wizard_guides()}

    @router.post("/api/tunnel/configure")
    async def api_tunnel_configure(body: TunnelConfig) -> dict[str, Any]:
        # Keep previously saved token when user saves domain/flags without re-entering password box
        prev = runtime_cfg.tunnel
        if body.mode == prev.mode:
            if not body.token and prev.token:
                body.token = prev.token
            if not body.ngrok_authtoken and prev.ngrok_authtoken:
                body.ngrok_authtoken = prev.ngrok_authtoken
        runtime_cfg.tunnel = body
        t_mgr.config = body
        _save_cfg()
        return {
            "configured": True,
            "config": _redact_tunnel_config(body),
            "active_missions_preserved": len(hub.task_store.list_missions()),
        }

    @router.post("/api/tunnel/start")
    async def api_tunnel_start() -> dict[str, Any]:
        st = await t_mgr.start(runtime_cfg.tunnel)
        return {
            "mode": st.mode,
            "running": st.running,
            "public_url": st.public_url,
            "protocol": st.protocol,
            "error": st.error,
            "note": st.note,
        }

    @router.post("/api/tunnel/stop")
    async def api_tunnel_stop() -> dict[str, Any]:
        await t_mgr.stop()
        return {"running": False, "mode": runtime_cfg.tunnel.mode}

    @router.get("/api/accounts")
    async def api_accounts() -> list[dict[str, Any]]:
        return _serialize_accounts()

    @router.post("/api/accounts/login-session")
    async def api_login_session_start() -> dict[str, Any]:
        try:
            sess = await login_mgr.start()
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return sess.to_dict()

    @router.get("/api/accounts/login-session/{session_id}")
    async def api_login_session_status(session_id: str) -> dict[str, Any]:
        sess = login_mgr.status(session_id)
        if sess is None:
            raise HTTPException(status_code=404, detail="登录会话不存在")
        return sess.to_dict()

    @router.post("/api/accounts/{account_id}/label")
    async def api_set_account_label(account_id: str, body: AccountLabelRequest) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        label = body.label.strip() or slot.config.email or slot.config.account_id
        slot.config.label = label
        _sync_account_cfg(slot.config)
        return {"account_id": account_id, "label": label}

    @router.post("/api/accounts/{account_id}/pause")
    async def api_pause_account(account_id: str, body: AccountPauseRequest) -> dict[str, Any]:
        if account_id not in pool.slots:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        if body.paused:
            notice = f"账号 {account_id} 已被用户暂停"
            res = await pause_account(account_id, pool=pool, hub=hub, notice=notice)
            await asyncio.sleep(1.5)
            with contextlib.suppress(Exception):
                await pool.hibernate_slot(account_id)
            res["hibernated"] = bool(pool.slots[account_id].hibernated)
        else:
            sched = getattr(app.state, "scheduler", None)
            res = await resume_account(account_id, pool=pool, hub=hub, scheduler=sched)
        return {"account_id": account_id, **res}

    @router.post("/api/accounts/{account_id}/open-gemini")
    async def api_open_account_gemini(account_id: str) -> dict[str, Any]:
        from gembridge.browser.gemini_link import open_gemini_page

        if account_id not in pool.slots:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        res = await open_gemini_page(
            pool, "https://gemini.google.com/app", account_id=account_id
        )
        return {"account_id": account_id, **res}

    @router.delete("/api/accounts/{account_id}")
    async def api_delete_account(account_id: str) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        with contextlib.suppress(Exception):
            await pause_account(account_id, pool=pool, hub=hub, notice=f"账号 {account_id} 已被删除")
        with contextlib.suppress(Exception):
            await pool.hibernate_slot(account_id)
        profile_dir = Path(slot.profile_dir)
        pool.slots.pop(account_id, None)
        hub.auth.worker_keys.pop(account_id, None)
        runtime_cfg.accounts = [a for a in runtime_cfg.accounts if a.account_id != account_id]
        runtime_cfg.worker_keys.pop(account_id, None)
        _save_cfg()
        with contextlib.suppress(OSError):
            if profile_dir.is_dir():
                shutil.rmtree(profile_dir, ignore_errors=True)
        return {"deleted": account_id}

    @router.post("/api/accounts/refresh-usage")
    async def api_refresh_account_usage() -> dict[str, Any]:
        await refresh_all_usage(pool, wake_if_hibernated=True)
        _persist_account_states()
        return {"accounts": _serialize_accounts(), "usable": usable_account_count(pool)}

    @router.post("/api/accounts")
    async def api_add_account(body: AccountCreateRequest) -> dict[str, Any]:
        if body.account_id:
            account_id = body.account_id
        else:
            idx = 1
            while f"account-{idx}" in pool.slots:
                idx += 1
            account_id = f"account-{idx}"
        cfg = AccountSlotConfig(
            account_id=account_id,
            label=body.label or f"账号 {len(pool.slots) + 1}",
            cdp_port=body.cdp_port,
        )
        slot = pool.register_account(cfg)
        wkey = hub.auth.ensure_worker_key(cfg.account_id)
        _sync_account_cfg(slot.config)
        return {
            "account_id": slot.config.account_id,
            "cdp_port": slot.cdp_port,
            "worker_mcp_url": f"{_public_base()}/mcp/worker-{slot.config.account_id}/{wkey}",
        }

    @router.post("/api/accounts/{account_id}/model-mode")
    async def api_set_account_model_mode(
        account_id: str,
        body: ModelModeUpdateRequest,
    ) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        if body.model_mode == "custom" and not body.custom_model_label:
            raise HTTPException(status_code=400, detail="Custom 模式必须明确选择模型。")
        slot.config.model_mode = body.model_mode
        slot.config.custom_model_label = body.custom_model_label
        slot.config.custom_thinking_tier = body.custom_thinking_tier
        _sync_account_cfg(slot.config)
        return {
            "account_id": account_id,
            "model_mode": slot.config.model_mode,
            "custom_model_label": slot.config.custom_model_label,
            "custom_thinking_tier": slot.config.custom_thinking_tier,
        }

    @router.post("/api/accounts/{account_id}/visibility")
    async def api_toggle_account_visibility(
        account_id: str,
        body: VisibilityToggleRequest,
    ) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        try:
            updated = await pool.switch_account_visibility(account_id, visible=body.visible)
        except (RuntimeError, TimeoutError, OSError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        _sync_account_cfg(updated.config)
        _persist_account_states()
        wkey = hub.auth.ensure_worker_key(account_id)
        return {
            "account_id": account_id,
            "visible_requested": body.visible,
            "visible": updated.visible,
            "mode": updated.isolated_proc.mode if updated.isolated_proc else None,
            "email": updated.config.email,
            "profile_dir": str(updated.profile_dir),
            "worker_mcp_url": f"{_public_base()}/mcp/worker-{account_id}/{wkey}",
            "message": (
                "已弹出可见浏览器窗口（gemini.google.com/app），完成登录/验证后点击收回后台。"
                if body.visible
                else "已保存登录态并收回后台隔离桌面运行。"
            ),
        }

    @router.post("/api/accounts/{account_id}/discover-models")
    async def api_discover_models(account_id: str) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        if slot.cdp_client is None or slot.hibernated:
            try:
                slot = await pool.ensure_started(account_id, visible=False)
            except (RuntimeError, TimeoutError, OSError) as exc:
                return {"account_id": account_id, "models": [], "note": f"未能启动浏览器探测：{exc}"}
        assert slot.cdp_client is not None
        page_sid = await slot.cdp_client.ensure_page_session()
        caps = await slot.cdp_client.discover_account_models(session_id=page_sid)
        slot.capabilities = caps
        if caps.account_email and not slot.config.email:
            slot.config.email = caps.account_email
            _sync_account_cfg(slot.config)
        return {
            "account_id": account_id,
            "email": slot.config.email,
            "models": [
                {"label": m.label, "thinking_tiers": m.thinking_tiers} for m in caps.models
            ],
        }

    @router.get("/api/snapshots")
    async def api_snapshots() -> dict[str, Any]:
        return {"snapshots": _collect_snapshots(hub, runtime_cfg.cas_max_bytes)}

    @router.post("/api/snapshots/{snapshot_id}/rollback")
    async def api_rollback_snapshot(snapshot_id: str) -> dict[str, Any]:
        try:
            return await hub.dispatcher.call_tool(
                "rollback_changeset",
                {"snapshot_id": snapshot_id},
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @router.get("/api/doctor")
    async def api_doctor() -> dict[str, Any]:
        checks = run_doctor_checks(
            hub,
            config=runtime_cfg,
            tunnel_manager=t_mgr,
            worker_pool=pool,
            resolver=res,
            antigravity_home=antigravity_home,
        )
        return {"checks": checks, "count": len(checks)}

    def _plugin_path() -> Path:
        if runtime_cfg.plugin_dir:
            return Path(runtime_cfg.plugin_dir)
        if antigravity_home is not None:
            return detect_antigravity_installations(home_dir=antigravity_home).plugin_dir
        return gb_paths.plugin_dir()

    def _sync_plugin_mcp_config() -> None:
        """Keep installed Antigravity plugin mcp_config.json aligned with port/hub_key."""
        if antigravity_home is not None:
            return
        with contextlib.suppress(Exception):
            if (_plugin_path() / "plugin.json").is_file():
                install_antigravity_plugin(
                    hub_url=f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}",
                    hub_key=hub.auth.hub_key,
                    plugin_dir=_plugin_path(),
                )

    def _ensure_plugin_junction(link: Path, target: Path) -> None:
        import subprocess

        def _is_junction(path: Path) -> bool:
            fn = getattr(path, "is_junction", None)
            return bool(fn and fn())

        link.parent.mkdir(parents=True, exist_ok=True)
        if _is_junction(link):
            with contextlib.suppress(OSError):
                if link.exists() and link.resolve() == target.resolve():
                    return
            # Junction may be broken (target moved/deleted): still remove the link itself first.
            link.rmdir()
        elif link.is_symlink():
            with contextlib.suppress(OSError):
                if link.resolve() == target.resolve():
                    return
            link.unlink()
        elif link.exists():
            with contextlib.suppress(OSError):
                if link.resolve() == target.resolve():
                    return
            if link.is_dir() and not any(link.iterdir()):
                link.rmdir()
            else:
                raise RuntimeError(
                    f"插件原位置 {link} 不是目录联接且非空，请先手动迁移后再选择路径。"
                )
        if os.name == "nt":
            subprocess.run(
                ["cmd", "/c", "mklink", "/J", str(link), str(target)],
                check=True,
                capture_output=True,
            )
        else:
            os.symlink(target, link, target_is_directory=True)

    @router.post("/api/config/paths/browser")
    async def api_set_browser_path(body: PathUpdateRequest) -> dict[str, Any]:
        old_root = Path(pool.resolver.select_storage_root())
        new_root = Path(body.path).expanduser().resolve()
        if new_root == old_root:
            return {"ok": True, "path": str(new_root), "migrated": 0}
        for aid, slot in list(pool.slots.items()):
            if not slot.hibernated:
                with contextlib.suppress(Exception):
                    await pool.hibernate_slot(aid)
        old_profiles = old_root / "profiles"
        new_profiles = new_root / "profiles"
        if new_profiles.is_dir() and any(new_profiles.iterdir()):
            raise HTTPException(status_code=400, detail="目标目录已有浏览器配置，请选择空目录。")
        new_profiles.mkdir(parents=True, exist_ok=True)
        migrated = 0
        if old_profiles.is_dir():
            for child in list(old_profiles.iterdir()):
                dst = new_profiles / child.name
                if dst.exists():
                    raise HTTPException(status_code=400, detail=f"目标已存在同名配置：{child.name}")
                shutil.move(str(child), str(dst))
                migrated += 1
            with contextlib.suppress(OSError):
                old_profiles.rmdir()
        for slot in pool.slots.values():
            old_p = Path(slot.profile_dir)
            with contextlib.suppress(ValueError):
                rel = old_p.relative_to(old_profiles)
                new_p = new_profiles / rel
                slot.profile_dir = new_p
                slot.config.profile_dir = str(new_p)
                with contextlib.suppress(Exception):
                    _sync_account_cfg(slot.config)
        os.environ["GEMBRIDGE_BROWSER_DIR"] = str(new_root)
        with contextlib.suppress(Exception):
            pool.resolver._env["GEMBRIDGE_BROWSER_DIR"] = str(new_root)
        runtime_cfg.browser_storage_dir = str(new_root)
        _persist_account_states()
        return {"ok": True, "path": str(new_root), "migrated": migrated}

    @router.post("/api/config/paths/plugin")
    async def api_set_plugin_path(body: PathUpdateRequest) -> dict[str, Any]:
        old_dir = _plugin_path()
        new_dir = Path(body.path).expanduser().resolve()
        if new_dir == old_dir:
            return {"ok": True, "path": str(new_dir), "migrated": False}
        if old_dir in new_dir.parents:
            raise HTTPException(
                status_code=400,
                detail=f"不能选择当前插件目录的子目录：{new_dir}",
            )
        migrated = False
        if new_dir in old_dir.parents:
            # User picked the parent folder (e.g. ...\antigravity for ...\antigravity\gembridge):
            # lift the plugin files one level up so the chosen folder becomes the plugin root.
            if new_dir != old_dir.parent:
                raise HTTPException(
                    status_code=400,
                    detail="只支持选择当前插件目录的上一级目录，或其它空目录。",
                )
            entries = list(old_dir.iterdir())
            conflicts = [entry.name for entry in entries if (new_dir / entry.name).exists()]
            if conflicts:
                raise HTTPException(
                    status_code=400,
                    detail=f"目标目录已有同名项目，无法合并：{', '.join(conflicts)}",
                )
            moved_pairs: list[tuple[Path, Path]] = []
            try:
                for entry in entries:
                    dst = new_dir / entry.name
                    shutil.move(str(entry), str(dst))
                    moved_pairs.append((dst, entry))
                old_dir.rmdir()
            except Exception as exc:
                for dst, src in reversed(moved_pairs):
                    with contextlib.suppress(OSError):
                        shutil.move(str(dst), str(src))
                raise HTTPException(status_code=400, detail=f"迁移插件目录失败：{exc}") from exc
            migrated = bool(moved_pairs)
        else:
            if new_dir.exists():
                if not new_dir.is_dir() or any(new_dir.iterdir()):
                    raise HTTPException(
                        status_code=400,
                        detail="目标目录非空，请选择空目录（或当前插件的上一级目录）。",
                    )
                new_dir.rmdir()  # empty placeholder; shutil.move recreates it with plugin files
            new_dir.parent.mkdir(parents=True, exist_ok=True)
            if old_dir.is_dir():
                try:
                    shutil.move(str(old_dir), str(new_dir))
                except Exception as exc:
                    raise HTTPException(status_code=400, detail=f"迁移插件目录失败：{exc}") from exc
                migrated = True
            else:
                new_dir.mkdir(parents=True, exist_ok=True)
        runtime_cfg.plugin_dir = str(new_dir)
        os.environ["GEMBRIDGE_PLUGIN_DIR"] = str(new_dir)
        _save_cfg()
        if antigravity_home is None:
            try:
                _ensure_plugin_junction(
                    Path.home() / ".gemini" / "config" / "plugins" / "gembridge", new_dir
                )
            except Exception as exc:
                raise HTTPException(
                    status_code=500,
                    detail=f"插件已迁移到 {new_dir}，但更新 Antigravity 目录联接失败：{exc}",
                ) from exc
        return {"ok": True, "path": str(new_dir), "migrated": migrated}

    @router.post("/api/doctor/fix/{fix_id}")
    async def api_doctor_fix(fix_id: str) -> dict[str, Any]:
        if fix_id == "install_plugin":
            rep = install_antigravity_plugin(
                home_dir=antigravity_home,
                hub_url=f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}",
                hub_key=hub.auth.hub_key,
                plugin_dir=_plugin_path(),
            )
            return {"ok": True, "fix_id": fix_id, "detail": f"已安装插件至 {rep.plugin_dir}"}
        if fix_id == "ensure_storage":
            path = res.select_storage_root()
            path.mkdir(parents=True, exist_ok=True)
            return {"ok": True, "fix_id": fix_id, "detail": f"已确保目录可写：{path}"}
        if fix_id == "ensure_default_account":
            slot = pool.register_account(AccountSlotConfig(account_id="default", label="默认 Gemini 账号"))
            hub.auth.ensure_worker_key("default")
            _sync_account_cfg(slot.config)
            return {
                "ok": True,
                "fix_id": fix_id,
                "detail": f"已创建槽位 {slot.config.account_id} (CDP {slot.cdp_port})",
            }
        return JSONResponse(
            {"ok": False, "fix_id": fix_id, "detail": "该项需手动确认处理。"},
            status_code=400,
        )

    @router.get("/api/integrations/status")
    async def api_integrations_status() -> dict[str, Any]:
        paths = detect_antigravity_installations(home_dir=antigravity_home, plugin_dir=_plugin_path())
        return {
            "antigravity_plugin_installed": (paths.plugin_dir / "plugin.json").is_file(),
            "antigravity_plugin_dir": str(paths.plugin_dir),
            "antigravity_app_dir": str(paths.app_dir) if paths.app_dir else None,
            "agy_cli_detected": paths.cli_exists,
        }

    @router.post("/api/integrations/install")
    async def api_integrations_install(body: IntegrationInstallRequest) -> dict[str, Any]:
        hub_url = f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}"
        if body.target == "antigravity":
            rep = install_antigravity_plugin(
                home_dir=antigravity_home,
                hub_url=hub_url,
                hub_key=hub.auth.hub_key,
                plugin_dir=_plugin_path(),
            )
            return {"ok": True, "target": "antigravity", "path": str(rep.plugin_dir)}
        if not body.project_dir:
            raise HTTPException(status_code=400, detail="请提供目标项目目录 project_dir。")
        if body.target == "cursor":
            p = export_cursor_mcp(body.project_dir, hub_url=hub_url, hub_key=hub.auth.hub_key)
            return {"ok": True, "target": "cursor", "path": str(p)}
        if body.target == "claude":
            p = export_claude_code_mcp(body.project_dir, hub_url=hub_url, hub_key=hub.auth.hub_key)
            return {"ok": True, "target": "claude", "path": str(p)}
        p = export_generic_mcp(
            body.project_dir,
            filename=body.filename,
            hub_url=hub_url,
            hub_key=hub.auth.hub_key,
        )
        return {"ok": True, "target": "custom", "path": str(p)}

    @router.post("/api/integrations/uninstall")
    async def api_integrations_uninstall() -> dict[str, Any]:
        return uninstall_antigravity_plugin(home_dir=antigravity_home, restore_backup=False, plugin_dir=_plugin_path())

    @router.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        await websocket.accept()
        try:
            while True:
                await websocket.send_json({"type": "overview", "data": _overview_payload()})
                await asyncio.sleep(3.0)
        except WebSocketDisconnect:
            return

    app.include_router(router)
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
    return router


def build_full_app(
    hub: GemBridgeHub,
    *,
    config_store: ConfigStore | None = None,
    tunnel_manager: TunnelManager | None = None,
    worker_pool: MultiAccountWorkerPool | None = None,
    resolver: BrowserEnvironmentResolver | None = None,
    antigravity_home: Path | None = None,
    scheduler: BackgroundMissionScheduler | None = None,
    enable_scheduler: bool = True,
) -> FastAPI:
    """Create the complete single-port GemBridge Studio FastAPI app with active lifespan."""
    res = resolver or BrowserEnvironmentResolver()
    pool = worker_pool or MultiAccountWorkerPool(resolver=res, app_names=[hub.server_name])
    hub.dispatcher.availability_checker = lambda: availability_status(pool)
    pool.running_task_provider = hub.task_store.running_tasks

    def _record_dispatch_tool_activity(
        account_id: str | None, project_id: str, task_completed: bool
    ) -> None:
        pool.record_tab_activity(
            account_id,
            project_id,
            tool_calls_delta=0 if task_completed else 1,
            task_completed=task_completed,
        )

    hub.dispatcher.on_tool_activity = _record_dispatch_tool_activity
    sched = scheduler or (BackgroundMissionScheduler(hub, pool) if enable_scheduler else None)

    @contextlib.asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if sched is not None:
            await sched.start()
        auto_tunnel_task: asyncio.Task[None] | None = None
        tcfg = getattr(tunnel_manager, "config", None)
        if tunnel_manager is not None and getattr(tcfg, "mode", "cloudflare_quick") in (
            "cloudflare_named",
            "ngrok",
        ):
            async def _auto_tunnel() -> None:
                with contextlib.suppress(Exception):
                    await tunnel_manager.start()

            auto_tunnel_task = asyncio.create_task(_auto_tunnel(), name="gembridge-auto-tunnel")

        async def _probe_accounts_missing_email() -> None:
            from gembridge.browser.usage_ops import refresh_usage

            for aid, slot in list(pool.slots.items()):
                if slot.config.email or slot.paused:
                    continue
                with contextlib.suppress(Exception):
                    await refresh_usage(pool, aid, wake_if_hibernated=True)
            persist = getattr(_app.state, "persist_accounts", None)
            if callable(persist):
                with contextlib.suppress(Exception):
                    persist()

        probe_task: asyncio.Task[None] | None = None
        if any(not s.config.email and not s.paused for s in pool.slots.values()):
            probe_task = asyncio.create_task(
                _probe_accounts_missing_email(), name="gembridge-startup-account-probe"
            )
        try:
            yield
        finally:
            if auto_tunnel_task is not None and not auto_tunnel_task.done():
                auto_tunnel_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await auto_tunnel_task
            if probe_task is not None and not probe_task.done():
                probe_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await probe_task
            if sched is not None:
                await sched.stop()
            if tunnel_manager is not None:
                with contextlib.suppress(Exception):
                    await tunnel_manager.stop()
            for aid in list(pool.slots.keys()):
                if not pool.slots[aid].hibernated:
                    with contextlib.suppress(Exception):
                        await pool.hibernate_slot(aid)

    app = create_app(hub)
    app.add_middleware(LoopbackGuardMiddleware)
    app.router.lifespan_context = _lifespan
    app.state.scheduler = sched
    app.state.worker_pool = pool
    _upd_state_dir = config_store.state_dir if config_store is not None else gb_paths.state_dir()
    app.state.updater = AppUpdater(_upd_state_dir, install_dir=gb_paths.project_root())
    attach_ui(
        app,
        hub,
        config_store=config_store,
        tunnel_manager=tunnel_manager,
        worker_pool=pool,
        resolver=res,
        antigravity_home=antigravity_home,
    )
    return app
