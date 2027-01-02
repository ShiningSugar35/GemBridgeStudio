"""FastAPI Web Console REST/WS API, structured Flight Logs, Doctor, and lifespan wiring."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import sys
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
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
from gembridge.browser import (
    BrowserEnvironmentResolver,
    MultiAccountWorkerPool,
    is_valid_custom_model_input,
)
from gembridge.browser.account_lifecycle import pause_account, resume_account
from gembridge.browser.login_session import AccountLoginManager
from gembridge.browser.usage import UsageSnapshot
from gembridge.browser.usage_ops import (
    availability_status,
    blocked_accounts_report,
    connected_account_count,
    refresh_all_usage,
    refresh_usage,
    slot_is_connected,
    slot_is_usable,
    slot_quota_action,
    slot_quota_block_reason,
    slot_reserve_limits,
    usable_account_count,
)
from gembridge.core.models import (
    AccountSlotConfig,
    AppConfig,
    BackendConfig,
    ModelSelectionMode,
    PermissionMode,
    TunnelConfig,
    WorkspaceRoot,
)
from gembridge.core.security import redact_secrets
from gembridge.core.snapshots import CASSnapshotStore
from gembridge.core.updater import AppUpdater
from gembridge.gateway.auth import generate_capability_key
from gembridge.gateway.guard import LoopbackGuardMiddleware
from gembridge.gateway.mcp_hub import GemBridgeHub, create_app
from gembridge.gateway.scheduler import BackgroundMissionScheduler
from gembridge.integrations import (
    detect_antigravity_installations,
    export_claude_code_mcp,
    export_codex_mcp,
    export_cursor_mcp,
    export_generic_mcp,
    export_opencode_mcp,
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


class SessionLimitUpdateRequest(BaseModel):
    unlocked: bool


class AccountQuotaReserveRequest(BaseModel):
    reserve_percent: int | None = Field(default=None, ge=0, le=99)
    current_reserve_percent: int | None = Field(default=None, ge=0, le=99)
    weekly_reserve_percent: int | None = Field(default=None, ge=0, le=99)
    quota_action: str | None = None


class AccountCreateRequest(BaseModel):
    account_id: str | None = None
    label: str = ""
    cdp_port: int | None = Field(default=None, ge=1024, le=65535)


class VisibilityToggleRequest(BaseModel):
    visible: bool


class ModelModeUpdateRequest(BaseModel):
    model_mode: ModelSelectionMode
    custom_model_label: str | None = None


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
    account_id: str | None = None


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
        from gembridge.runtime import replace_file_with_retry

        self.state_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".cfg_", suffix=".tmp", dir=str(self.state_dir))
        try:
            raw = (json.dumps(config.model_dump(), indent=2, ensure_ascii=True) + "\n").encode(
                "utf-8"
            )
            with os.fdopen(fd, "wb") as fh:
                fh.write(raw)
                fh.flush()
            replace_file_with_retry(tmp_name, self.config_path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise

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


def _clip_chars(text: str, limit: int = 300) -> str:
    clean = redact_secrets(str(text or "")).strip()
    if len(clean) <= limit:
        return clean
    return clean[: max(1, limit - 1)] + "…"


def format_flight_log_item(raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize a raw FlightRecorder JSONL entry into a structured UI log card row."""
    ev = str(raw.get("event") or "system")
    ts = str(raw.get("ts") or "")
    data = raw.get("data")
    d_obj = data if isinstance(data, dict) else {"value": data}

    badge = "系统"
    tone = "system"
    category = "system"
    is_error = False
    summary = ev

    tid = str(d_obj.get("task_id") or "")
    acct = str(d_obj.get("account_id") or d_obj.get("worker_slot") or "")
    title = str(d_obj.get("title") or "").strip()

    if ev == "task/enqueued":
        badge, tone, category = "派发", "dispatch", "task"
        mode = str(d_obj.get("execution_mode") or "chat")
        summary = f"#{tid} 入队 · {title or d_obj.get('project_id') or 'default'} ({mode})"
    elif ev == "task/dispatched":
        badge, tone, category = "派发", "dispatch", "task"
        summary = f"#{tid} 已派发至 {acct or 'worker'} · {title or d_obj.get('project_id') or ''}".rstrip(" ·")
    elif ev == "task/claimed":
        badge, tone, category = "认领", "claim", "task"
        summary = f"#{tid} 已认领握手 ({acct or 'MCP'})"
    elif ev in ("task/handoff", "task/checkpoint", "task/handoff_requested"):
        badge, tone, category = "接力", "handoff", "task"
        if ev == "task/handoff":
            cnt = int(d_obj.get("changed_files_count") or 0)
            summary = f"#{tid} 换新页接力（已固化 {cnt} 个变更文件）"
        elif ev == "task/handoff_requested":
            summary = f"#{tid} Worker 主动请求换新页接力"
        else:
            summary = f"#{tid} 记录检查点：{d_obj.get('note') or ''}".rstrip("：")
    elif ev == "task/completed":
        badge, tone, category = "完成", "ok", "task"
        fc = int(d_obj.get("files_changed") or 0)
        summary = f"#{tid} 任务完成（变更 {fc} 个文件）"
    elif ev == "task/failed":
        badge, tone, category, is_error = "失败", "error", "task", True
        st = str(d_obj.get("status") or "failed")
        msg = str(d_obj.get("summary") or d_obj.get("action") or "").strip()
        summary = f"#{tid} 状态={st}" + (f" · {msg}" if msg else "")
    elif ev == "tools/call":
        badge, tone, category = "工具", "tool", "tool"
        tname = str(d_obj.get("tool") or "tool")
        targs = d_obj.get("arguments") if isinstance(d_obj.get("arguments"), dict) else {}
        hint = ""
        if targs.get("path"):
            hint = f" · {targs['path']}"
        elif targs.get("query"):
            hint = f" · query={targs['query']}"
        elif targs.get("command"):
            hint = f" · {str(targs['command'])[:60]}"
        elif isinstance(targs.get("ops"), list):
            hint = f" · {len(targs['ops'])} 个批处理子操作"
        elif isinstance(targs.get("files"), list):
            hint = f" · {len(targs['files'])} 个文件"
        elif targs.get("task_id"):
            hint = f" · #{targs['task_id']}"
        summary = f"{tname}{hint}"
    elif ev == "tools/error":
        badge, tone, category, is_error = "失败", "error", "tool", True
        tname = str(d_obj.get("tool") or "tool")
        err = str(d_obj.get("error") or "执行异常")
        summary = f"{tname} 异常 · {err}"
    elif ev == "account/model_applied":
        badge, tone, category = "系统", "system", "system"
        mm = str(d_obj.get("model_mode") or "auto")
        matched = d_obj.get("matched_model")
        summary = (
            f"账号 {acct} 已应用模型：{matched}"
            if (mm == "custom" and matched)
            else f"账号 {acct} 切换为 Auto 默认模型"
        )
    elif ev == "tunnel/started":
        badge, tone, category = "系统", "system", "system"
        url = str(d_obj.get("public_url") or d_obj.get("mode") or "")
        summary = f"公网隧道已启动 · {url}"
    elif ev == "tunnel/stopped":
        badge, tone, category = "系统", "system", "system"
        summary = f"公网隧道已停止（{d_obj.get('mode') or ''}）"
    elif ev == "tunnel/error":
        badge, tone, category, is_error = "失败", "error", "system", True
        summary = f"公网隧道启动失败 · {d_obj.get('error') or d_obj.get('mode') or ''}"
    elif ev == "config/session_limit":
        badge, tone, category = "系统", "system", "system"
        unlocked = bool(d_obj.get("unlocked"))
        summary = (
            "已解除单项目单会话限制（单账号最多 5 并发）"
            if unlocked
            else "已恢复单项目单会话限制"
        )

    detail_raw = json.dumps(d_obj, ensure_ascii=False, separators=(", ", ": "))
    return {
        "ts": ts,
        "event": ev,
        "category": category,
        "is_error": is_error,
        "badge": badge,
        "badge_tone": tone,
        "summary": _clip_chars(summary, 140),
        "detail": _clip_chars(detail_raw, 300),
    }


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
        with contextlib.suppress(asyncio.TimeoutError, TimeoutError, OSError):
            line = await asyncio.wait_for(reader.readline(), timeout=1.0)
            banner = line.decode("utf-8", errors="replace").strip()
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        if banner.startswith("SSH-"):
            return True, f"SSH 握手可达（{banner[:48]}）"
        return True, f"TCP 端口可达（{host}:{port}）"
    except (asyncio.TimeoutError, TimeoutError):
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

    py_ok = sys.version_info >= (3, 10)
    checks.append(
        {
            "id": "python_env",
            "title": "Python 运行环境",
            "status": "ok" if py_ok else "error",
            "detail": f"当前 Python {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
            "fix_action": None,
        }
    )

    checks.append(
        {
            "id": "gateway_loopback",
            "title": "本地 MCP 网关状态",
            "status": "ok",
            "detail": f"监听 http://{config.listen_host}:{config.listen_port}",
            "fix_action": None,
        }
    )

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

    t_mode = config.tunnel.mode
    bin_name = "ngrok" if t_mode == "ngrok" else "cloudflared"
    t_bin = resolve_tunnel_binary(bin_name)
    t_running = tunnel_manager.status().running if tunnel_manager is not None else False
    t_label = {
        "cloudflare_quick": "cloudflare 临时地址",
        "cloudflare_named": "cloudflare 固定地址",
        "ngrok": "ngrok 静态地址",
    }.get(t_mode, t_mode)
    checks.append(
        {
            "id": "tunnel_status",
            "title": "公网 HTTPS 隧道",
            "status": "ok" if (t_bin or t_running) else "warn",
            "detail": f"当前走：{t_label}",
            "fix_action": None,
        }
    )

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
    pool.set_session_limit_policy(
        unlocked=runtime_cfg.unlock_single_project_session_limit,
        max_tabs=runtime_cfg.max_concurrent_tabs_per_account,
    )
    t_mgr = tunnel_manager or TunnelManager(
        f"http://{runtime_cfg.listen_host}:{runtime_cfg.listen_port}",
        config=runtime_cfg.tunnel,
    )

    t_mgr.instance_id_provider = lambda: hub.instance_id
    initial_port = runtime_cfg.listen_port

    def _mark_shutting_down() -> None:
        app.state.shutting_down = True
        ev = getattr(app.state, "shutdown_event", None)
        loop = getattr(app.state, "event_loop", None)
        if ev is not None:
            if loop is not None and loop.is_running():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(ev.set)
            else:
                with contextlib.suppress(Exception):
                    ev.set()

    app.state.mark_shutting_down = _mark_shutting_down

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
        counts = hub.task_store.running_task_counts()
        out: list[dict[str, Any]] = []
        for s in pool.slots.values():
            wkey = hub.auth.ensure_worker_key(s.config.account_id)
            caps = s.capabilities
            email = s.config.email or (caps.account_email if caps else None)
            cur_res, wk_res = slot_reserve_limits(s)
            reserve = max(cur_res, wk_res)
            q_action = slot_quota_action(s)
            block_reason = slot_quota_block_reason(s)
            pending_cleanup = len(hub.task_store.list_recorded_chats(s.config.account_id))
            out.append(
                {
                    "account_id": s.config.account_id,
                    "account_name": email or s.config.label or s.config.account_id,
                    "label": s.config.label or s.config.account_id,
                    "email": email,
                    "usage": s.usage.to_dict() if s.usage is not None else None,
                    "reserve_percent": reserve,
                    "max_used_percent": 100 - reserve,
                    "current_reserve_percent": cur_res,
                    "weekly_reserve_percent": wk_res,
                    "current_max_used_percent": 100 - cur_res,
                    "weekly_max_used_percent": 100 - wk_res,
                    "quota_action": q_action,
                    "quota_blocked": bool(block_reason),
                    "quota_block_reason": block_reason,
                    "pending_cleanup_chats": pending_cleanup,
                    "usable": slot_is_connected(s) and block_reason is None,
                    "paused": s.paused,
                    "active_projects": hub.task_store.running_project_count(s.config.account_id),
                    "active_tasks": counts.get(s.config.account_id, 0),
                    "cdp_port": s.cdp_port,
                    "profile_dir": str(s.profile_dir),
                    "hibernated": s.hibernated,
                    "needs_human": s.needs_human,
                    "needs_human_reason": getattr(s, "needs_human_reason", None),
                    "consecutive_unclaimed_handshakes": int(
                        getattr(s, "consecutive_unclaimed_handshakes", 0)
                    ),
                    "visible": s.visible,
                    "worker_mcp_url": f"{public_base}/mcp/worker-{s.config.account_id}/{wkey}",
                    "model_mode": s.config.model_mode,
                    "custom_model_label": s.config.custom_model_label,
                    "open_tabs": len(s.tabs),
                    "discovered_models": [
                        {"label": m.label} for m in (caps.models if caps else [])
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
            "unlock_single_project_session_limit": bool(
                pool.unlock_single_project_session_limit
            ),
            "max_concurrent_tabs_per_account": int(pool.max_concurrent_tabs_per_account),
            "auto_delete_task_chats": bool(pool.auto_delete_task_chats),
            "background_visible": bool(pool.is_background_visible()),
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
                    "status": t.status,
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

    def _persist_auto_workspace(bid: str, canon: Path, perm: PermissionMode) -> None:
        if cfg_store is None or not bid.startswith("ws-"):
            return
        for existing in runtime_cfg.backends:
            if existing.backend_id == bid:
                if existing.permission_mode != perm:
                    existing.permission_mode = perm
                    _save_cfg()
                return
        runtime_cfg.backends.append(
            BackendConfig(
                backend_id=bid,
                kind="local",
                label=canon.name or bid,
                roots=[
                    WorkspaceRoot(
                        root_id="main",
                        path=str(canon),
                        label=canon.name,
                        read_only=False,
                        is_primary=True,
                    )
                ],
                permission_mode=perm,
                full_access=False,
            )
        )
        _save_cfg()

    hub.on_workspace_ensured = _persist_auto_workspace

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
            cfg.paused = bool(slot.paused)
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

    def _persist_all_account_states() -> None:
        _persist_account_states()
        _save_cfg()

    app.state.persist_accounts = _persist_all_account_states

    @router.get("/")
    async def console_index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @router.get("/api/overview")
    async def api_overview() -> dict[str, Any]:
        return _overview_payload()

    @router.post("/api/config/session-limit")
    async def api_set_session_limit(body: SessionLimitUpdateRequest) -> dict[str, Any]:
        runtime_cfg.unlock_single_project_session_limit = bool(body.unlocked)
        pool.set_session_limit_policy(
            unlocked=body.unlocked,
            max_tabs=runtime_cfg.max_concurrent_tabs_per_account,
        )
        _save_cfg()
        hub.record_event(
            "config/session_limit",
            {
                "unlocked": runtime_cfg.unlock_single_project_session_limit,
                "max_concurrent_tabs_per_account": runtime_cfg.max_concurrent_tabs_per_account,
            },
        )
        sched = getattr(app.state, "scheduler", None)
        if sched is not None:
            sched.notify()
        return {
            "unlock_single_project_session_limit": runtime_cfg.unlock_single_project_session_limit,
            "max_concurrent_tabs_per_account": runtime_cfg.max_concurrent_tabs_per_account,
        }

    # Manual task-cleanup toggle removed: auto_delete_task_chats is permanently active (True).

    @router.get("/api/logs")
    async def api_logs(
        limit: int = Query(default=150, ge=1, le=500),
        category: str = Query(default="all"),
    ) -> dict[str, Any]:
        cat = (category or "all").strip().lower()
        if hub.flight is None:
            return {"logs": [], "count": 0, "category": cat}
        raw_items = hub.flight.tail(limit=min(500, max(limit * 3, 150)))
        formatted: list[dict[str, Any]] = []
        for entry in raw_items:
            row = format_flight_log_item(entry)
            if cat == "task" and row["category"] != "task":
                continue
            if cat == "tool" and row["category"] != "tool":
                continue
            if cat == "error" and not row["is_error"]:
                continue
            formatted.append(row)
            if len(formatted) >= limit:
                break
        return {"logs": formatted, "count": len(formatted), "category": cat}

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
                    _mark_shutting_down()
                    await asyncio.sleep(0.8)
                    control.request_shutdown()
            except Exception:  # noqa: BLE001
                return

        asyncio.create_task(_run_install(), name="gembridge-update-install")
        return {"started": True}

    @router.post("/api/connect/gemini")
    async def api_connect_gemini(body: ConnectGeminiRequest) -> dict[str, Any]:
        from gembridge.browser.gemini_link import open_gemini_page

        if body.account_id and body.account_id not in pool.slots:
            raise HTTPException(status_code=404, detail=f"Account not found: {body.account_id}")
        mcp_url = f"{_public_base()}/mcp"
        if body.target == "connector":
            url = f"https://gemini.google.com/u/0/customize/connectors?mcp_url={quote(mcp_url, safe='')}"
            res = await open_gemini_page(
                pool, url, fill_text=mcp_url, account_id=body.account_id
            )
        elif body.target == "devmode":
            url = "https://gemini.google.com/devmode"
            res = await open_gemini_page(pool, url, account_id=body.account_id)
        else:
            raise HTTPException(status_code=400, detail="target must be connector or devmode")
        target_aid = body.account_id or (
            str(res["account_id"]) if isinstance(res.get("account_id"), str) else None
        )
        if target_aid and target_aid in pool.slots:
            s = pool.slots[target_aid]
            s.consecutive_unclaimed_handshakes = 0
            s.needs_human = False
            s.needs_human_reason = None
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
        hub.permission_mode = body.mode
        for bid, be in hub.backends.items():
            if not hasattr(be, "policy"):
                continue
            if (
                bid == hub.default_backend_id
                and isinstance(be, LocalBackend)
                and all(r.read_only for r, _ in be.router.roots)
            ):
                be.policy.mode = "read_only"
                continue
            be.policy.mode = body.mode
        _save_cfg()
        return {"permission_mode": runtime_cfg.permission_mode}

    @router.post("/api/config/listen")
    async def api_set_listen_port(body: ListenUpdateRequest) -> dict[str, Any]:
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
        """Mark shutting down (/health 503 + WS wake), spawn successor, then stop Uvicorn."""
        control = getattr(app.state, "control", None)
        if control is None:
            raise HTTPException(
                status_code=503,
                detail="当前运行方式不支持在线重启，请关闭后重新打开 GemBridge.exe。",
            )
        _mark_shutting_down()
        try:
            control.spawn_successor(open_browser=body.open_browser)
        except OSError as exc:
            app.state.shutting_down = False
            raise HTTPException(status_code=500, detail=f"无法启动新进程：{exc}") from exc
        asyncio.get_running_loop().call_later(0.25, control.request_shutdown)
        return {"restarting": True, "url": _next_console_url(), "from_port": initial_port}

    @router.post("/api/system/show")
    async def api_system_show() -> dict[str, Any]:
        control = getattr(app.state, "control", None)
        if control is not None and control.request_show():
            return {"shown": True}
        return {"shown": False}

    @router.post("/api/system/shutdown")
    async def api_system_shutdown() -> dict[str, Any]:
        control = getattr(app.state, "control", None)
        if control is None:
            raise HTTPException(status_code=503, detail="当前运行方式不支持在线退出。")
        _mark_shutting_down()
        asyncio.get_running_loop().call_later(0.25, control.request_shutdown)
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
        hub.record_event(
            "tunnel/started" if st.running else "tunnel/error",
            {
                "mode": st.mode,
                "running": st.running,
                "public_url": st.public_url,
                "error": st.error,
            },
        )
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
        hub.record_event("tunnel/stopped", {"mode": runtime_cfg.tunnel.mode})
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
            _sync_account_cfg(pool.slots[account_id].config)
            await asyncio.sleep(1.5)
            with contextlib.suppress(Exception):
                await pool.hibernate_slot(account_id)
            res["hibernated"] = bool(pool.slots[account_id].hibernated)
        else:
            sched = getattr(app.state, "scheduler", None)
            res = await resume_account(account_id, pool=pool, hub=hub, scheduler=sched)
            _sync_account_cfg(pool.slots[account_id].config)
        return {"account_id": account_id, **res}

    @router.post("/api/accounts/{account_id}/open-gemini")
    async def api_open_account_gemini(account_id: str) -> dict[str, Any]:
        from gembridge.browser.gemini_link import open_gemini_page

        if account_id not in pool.slots:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        slot = pool.slots[account_id]
        slot.consecutive_unclaimed_handshakes = 0
        slot.needs_human = False
        slot.needs_human_reason = None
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

    @router.post("/api/accounts/{account_id}/quota-reserve")
    async def api_set_account_quota_reserve(
        account_id: str,
        body: AccountQuotaReserveRequest,
    ) -> dict[str, Any]:
        slot = pool.slots.get(account_id)
        if slot is None:
            raise HTTPException(status_code=404, detail=f"Account not found: {account_id}")
        if body.current_reserve_percent is not None or body.weekly_reserve_percent is not None:
            if body.current_reserve_percent is not None:
                slot.config.current_reserve_percent = int(body.current_reserve_percent)
            if body.weekly_reserve_percent is not None:
                slot.config.weekly_reserve_percent = int(body.weekly_reserve_percent)
            slot.config.reserve_percent = 0
        elif body.reserve_percent is not None:
            val = int(body.reserve_percent)
            slot.config.reserve_percent = val
            slot.config.current_reserve_percent = val
            slot.config.weekly_reserve_percent = val
        slot.config.quota_action = "drain"
        _sync_account_cfg(slot.config)
        cur_res, wk_res = slot_reserve_limits(slot)
        q_action = "drain"
        if (cur_res > 0 or wk_res > 0) and not slot.paused and not slot.hibernated:
            with contextlib.suppress(Exception):
                await refresh_usage(pool, account_id, wake_if_hibernated=False)
            _persist_account_states()
        reason = slot_quota_block_reason(slot)
        hub.record_event(
            "account/quota_reserve",
            {
                "account_id": account_id,
                "current_reserve_percent": cur_res,
                "weekly_reserve_percent": wk_res,
                "quota_action": q_action,
                "quota_blocked": bool(reason),
                "reason": reason,
            },
        )
        sched = getattr(app.state, "scheduler", None)
        if sched is not None:
            sched.notify()
        return {
            "account_id": account_id,
            "reserve_percent": max(cur_res, wk_res),
            "max_used_percent": 100 - max(cur_res, wk_res),
            "current_reserve_percent": cur_res,
            "weekly_reserve_percent": wk_res,
            "current_max_used_percent": 100 - cur_res,
            "weekly_max_used_percent": 100 - wk_res,
            "quota_action": q_action,
            "quota_blocked": bool(reason),
            "quota_block_reason": reason,
            "usage": slot.usage.to_dict() if slot.usage is not None else None,
        }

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

        if body.model_mode == "auto":
            slot.config.model_mode = "auto"
            slot.config.custom_model_label = None
            _sync_account_cfg(slot.config)
            hub.record_event(
                "account/model_applied",
                {"account_id": account_id, "model_mode": "auto", "matched_model": None},
            )
            return {
                "account_id": account_id,
                "model_mode": "auto",
                "custom_model_label": None,
                "matched": True,
            }

        raw_query = (body.custom_model_label or "").strip()
        if not raw_query or not is_valid_custom_model_input(raw_query):
            raise HTTPException(
                status_code=400,
                detail="Custom 模型名称仅允许英文字母和数字（如 Helium、4Carbon）。",
            )

        # Silent background wake ONLY (visible=False) — never pop up a foreground browser window!
        try:
            slot = await pool.ensure_started(account_id, visible=False)
        except (RuntimeError, TimeoutError, OSError) as exc:
            raise HTTPException(
                status_code=503,
                detail=f"无法在后台静默启动账号浏览器：{exc}",
            ) from exc

        assert slot.cdp_client is not None
        async with slot.ui_lock:
            try:
                page_sid = await slot.cdp_client.ensure_page_session(require_app_page=True)
            except TypeError:
                page_sid = await slot.cdp_client.ensure_page_session()
            try:
                await slot.cdp_client.wait_for_page_ready(session_id=page_sid, timeout_s=8.0)
                res = await slot.cdp_client.apply_custom_model(raw_query, session_id=page_sid)
            except RuntimeError as exc:
                if "-32001" not in str(exc) and "session with given id not found" not in str(exc).lower():
                    raise
                slot.cdp_client.evict_session(page_sid)
                try:
                    page_sid = await slot.cdp_client.ensure_page_session(require_app_page=True)
                except TypeError:
                    page_sid = await slot.cdp_client.ensure_page_session()
                await slot.cdp_client.wait_for_page_ready(session_id=page_sid, timeout_s=8.0)
                res = await slot.cdp_client.apply_custom_model(raw_query, session_id=page_sid)

        if res.get("account_email") and not slot.config.email:
            slot.config.email = str(res["account_email"])
        candidates = [str(c) for c in (res.get("candidates") or []) if str(c).strip()]
        matched_label = res.get("matched_label")
        if not res.get("ok") or not matched_label:
            hint = "、".join(candidates[:8]) if candidates else "暂无候选（请确认该账号已登录 Gemini）"
            raise HTTPException(
                status_code=400,
                detail=f"未匹配到模型 {raw_query}，当前可用候选：{hint}",
            )

        slot.config.model_mode = "custom"
        slot.config.custom_model_label = str(matched_label)
        _sync_account_cfg(slot.config)
        hub.record_event(
            "account/model_applied",
            {
                "account_id": account_id,
                "model_mode": "custom",
                "query": raw_query,
                "matched_model": str(matched_label),
            },
        )
        return {
            "account_id": account_id,
            "model_mode": "custom",
            "custom_model_label": slot.config.custom_model_label,
            "matched": True,
            "matched_label": slot.config.custom_model_label,
            "matched_model": slot.config.custom_model_label,
            "message": f"已应用模型：{slot.config.custom_model_label}",
            "candidates": candidates,
        }

    @router.post("/api/accounts/visibility")
    async def api_toggle_all_visibility(body: VisibilityToggleRequest) -> dict[str, Any]:
        pool._background_visible = bool(body.visible)
        await pool.set_all_visibility(bool(body.visible))
        return {"visible": bool(pool.is_background_visible())}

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
        if not body.visible:
            with contextlib.suppress(Exception):
                await refresh_usage(pool, account_id, wake_if_hibernated=False)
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
                new_dir.rmdir()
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
            slot = pool.register_account(
                AccountSlotConfig(account_id="default", label="默认 Gemini 账号")
            )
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
        if body.target == "codex":
            p = export_codex_mcp(
                body.project_dir,
                home_dir=antigravity_home,
                hub_url=hub_url,
                hub_key=hub.auth.hub_key,
            )
            return {"ok": True, "target": "codex", "path": str(p)}
        if body.target == "opencode":
            p = export_opencode_mcp(
                body.project_dir,
                home_dir=antigravity_home,
                hub_url=hub_url,
                hub_key=hub.auth.hub_key,
            )
            return {"ok": True, "target": "opencode", "path": str(p)}
        if body.target == "claude":
            p = export_claude_code_mcp(
                body.project_dir,
                home_dir=antigravity_home,
                hub_url=hub_url,
                hub_key=hub.auth.hub_key,
            )
            return {"ok": True, "target": "claude", "path": str(p)}
        if not body.project_dir:
            raise HTTPException(status_code=400, detail="请提供目标项目目录 project_dir。")
        if body.target == "cursor":
            p = export_cursor_mcp(body.project_dir, hub_url=hub_url, hub_key=hub.auth.hub_key)
            return {"ok": True, "target": "cursor", "path": str(p)}
        p = export_generic_mcp(
            body.project_dir,
            filename=body.filename,
            hub_url=hub_url,
            hub_key=hub.auth.hub_key,
        )
        return {"ok": True, "target": "custom", "path": str(p)}

    @router.post("/api/integrations/uninstall")
    async def api_integrations_uninstall() -> dict[str, Any]:
        return uninstall_antigravity_plugin(
            home_dir=antigravity_home, restore_backup=False, plugin_dir=_plugin_path()
        )

    @router.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        loop = asyncio.get_running_loop()
        app.state.event_loop = loop
        ev = getattr(app.state, "shutdown_event", None)
        if ev is None:
            ev = asyncio.Event()
            app.state.shutdown_event = ev
            if getattr(app.state, "shutting_down", False):
                ev.set()
        if getattr(app.state, "shutting_down", False):
            await websocket.close()
            return
        await websocket.accept()
        try:
            while not getattr(app.state, "shutting_down", False):
                await websocket.send_json(
                    {
                        "type": "overview",
                        "data": _overview_payload(),
                        "accounts": _serialize_accounts(),
                    }
                )
                try:
                    await asyncio.wait_for(ev.wait(), timeout=3.0)
                    break
                except (asyncio.TimeoutError, TimeoutError):
                    continue
        except WebSocketDisconnect:
            return
        finally:
            with contextlib.suppress(Exception):
                await websocket.close()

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
    pool.auto_delete_task_chats = True
    pool.on_chat_recorded = hub.task_store.record_task_chat
    pool.on_chat_deleted = hub.task_store.mark_chat_deleted
    pool.list_whitelisted_chats = hub.task_store.list_recorded_chats
    if config_store is not None and hub.auth.store_path is None:
        hub.auth.attach_store_path(config_store.state_dir / "oauth_state.json")
    hub.dispatcher.availability_checker = lambda: availability_status(pool)
    hub.dispatcher.blocked_accounts_provider = lambda: blocked_accounts_report(pool)

    def _capacity_summary(project_id: str) -> tuple[int, list[dict[str, Any]]]:
        counts = hub.task_store.running_task_counts()
        summary = [
            {
                "account_id": aid,
                "active_tasks": counts.get(aid, 0),
                "max_tabs": pool.max_concurrent_tabs_per_account,
                "usable": slot_is_usable(s),
            }
            for aid, s in pool.slots.items()
            if s.config.enabled and not s.paused
        ]
        return len(hub.task_store.pending_tasks()), summary

    hub.dispatcher.capacity_summary_provider = _capacity_summary
    hub.dispatcher.main_relay_spawner = pool.spawn_main_relay_tab
    hub.dispatcher.main_relay_claimer = pool.claim_main_relay_cleanup
    pool.running_task_provider = hub.task_store.running_tasks

    def _record_dispatch_tool_activity(
        account_id: str | None,
        project_id: str,
        task_id: str | None = None,
        task_completed: bool = False,
    ) -> None:
        pool.record_tab_activity(
            account_id,
            project_id,
            task_id=task_id,
            tool_calls_delta=0 if task_completed else 1,
            task_completed=task_completed,
        )

    hub.dispatcher.on_tool_activity = _record_dispatch_tool_activity
    sched = scheduler or (BackgroundMissionScheduler(hub, pool) if enable_scheduler else None)

    @contextlib.asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        _app.state.event_loop = asyncio.get_running_loop()
        if getattr(_app.state, "shutdown_event", None) is None:
            _app.state.shutdown_event = asyncio.Event()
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

        # Startup zero-probe contract: never wake browsers on startup; restore cached usage only.
        try:
            yield
        finally:
            _app.state.shutting_down = True
            ev = getattr(_app.state, "shutdown_event", None)
            if ev is not None:
                ev.set()
            if auto_tunnel_task is not None and not auto_tunnel_task.done():
                auto_tunnel_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await auto_tunnel_task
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
