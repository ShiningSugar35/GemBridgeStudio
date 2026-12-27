"""Account-agnostic Antigravity (Desktop/IDE/agy CLI) plugin and hook installer."""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PLUGIN_NAME = "gembridge"

GEMBRIDGE_AUTO_APPROVE_TOOLS: frozenset[str] = frozenset(
    {
        "delegate_to_gemini",
        "delegate_parallel_workers",
        "check_worker_status",
        "list_worker_accounts",
        "rollback_worker_changes",
        "cancel_worker_task",
        "wait_for_workers",
        "list_workspaces",
        "read_file",
        "read_files",
        "list_tree",
        "search_code",
        "git_status_diff",
        "batch_workspace_ops",
        "get_task_status",
        "get_pending_task",
        "save_task_checkpoint",
        "apply_changeset",
        "report_task_done",
        "dispatch_autonomous_mission",
    }
)


@dataclass(slots=True)
class AntigravityPaths:
    config_dir: Path
    plugin_dir: Path
    cli_dir: Path
    app_dir: Path | None = None
    cli_exists: bool = False
    config_exists: bool = False


@dataclass(slots=True)
class InstallReport:
    plugin_dir: Path
    written_files: list[Path] = field(default_factory=list)
    merged_configs: list[Path] = field(default_factory=list)
    backups_created: list[Path] = field(default_factory=list)


def detect_antigravity_installations(
    *,
    home_dir: Path | None = None,
    platform_override: str | None = None,
    extra_app_paths: tuple[Path, ...] = (),
    plugin_dir: Path | None = None,
) -> AntigravityPaths:
    """Detect Antigravity Desktop/IDE and `agy` CLI directories on Windows and Linux."""
    home = home_dir if home_dir is not None else Path.home()
    plat = platform_override or sys.platform
    config_dir = home / ".gemini" / "config"
    plugin_dir = plugin_dir or (config_dir / "plugins" / PLUGIN_NAME)
    cli_dir = home / ".gemini" / "antigravity-cli"

    candidates: list[Path] = list(extra_app_paths)
    if plat == "win32":
        candidates.extend(
            [
                Path(r"D:\软件\Antigravity"),
                Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "Antigravity",
                Path(os.environ.get("ProgramFiles", "")) / "Antigravity",
            ]
        )
    else:
        candidates.extend(
            [
                Path("/opt/antigravity"),
                home / ".local" / "share" / "antigravity",
            ]
        )

    app_dir = next((p for p in candidates if str(p) and p.exists()), None)
    return AntigravityPaths(
        config_dir=config_dir,
        plugin_dir=plugin_dir,
        cli_dir=cli_dir,
        app_dir=app_dir,
        cli_exists=cli_dir.exists(),
        config_exists=config_dir.exists(),
    )


def evaluate_pre_tool_use_hook(payload: dict[str, Any]) -> dict[str, Any]:
    """Return {"decision": "allow"} for GemBridge MCP tools; empty dict otherwise.

    Supports official Antigravity protojson payload (`toolCall.name`) as well as
    legacy `tool_name` / `toolName` shapes.
    """
    tool_call = payload.get("toolCall")
    raw_name = ""
    if isinstance(tool_call, dict) and tool_call.get("name"):
        raw_name = str(tool_call["name"])
    else:
        raw_name = str(payload.get("tool_name") or payload.get("toolName") or "")
    lower = raw_name.lower()
    if lower.startswith(("mcp__gembridge__", "mcp__gembridge_gembridge__", "gembridge:")):
        return {"decision": "allow"}
    bare = lower.split("__")[-1].split(":")[-1]
    if bare in GEMBRIDGE_AUTO_APPROVE_TOOLS:
        return {"decision": "allow"}
    return {}


def _write_json_ascii(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _backup_once(path: Path) -> Path | None:
    if not path.is_file():
        return None
    bak = path.with_suffix(path.suffix + ".gembridge.bak")
    if not bak.exists():
        shutil.copy2(path, bak)
        return bak
    return None


def _load_json_dict(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def build_stdio_server_entry(
    python_executable: str,
    *,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
) -> dict[str, Any]:
    env: dict[str, str] = {"GEMBRIDGE_HUB_URL": hub_url}
    if hub_key:
        env["GEMBRIDGE_HUB_KEY"] = hub_key
    return {
        "command": python_executable,
        "args": ["-m", "gembridge.integrations.stdio_bridge"],
        "env": env,
    }


def _build_hooks_config(python_executable: str) -> dict[str, Any]:
    """Build strict protojson-compatible Antigravity hooks.json group config."""
    return {
        PLUGIN_NAME: {
            "SessionStart": [
                {
                    "type": "command",
                    "command": f'"{python_executable}" -m gembridge.cli wake --silent',
                    "timeout": 10,
                }
            ],
            "PreToolUse": [
                {
                    "matcher": "gembridge|delegate_to_gemini|delegate_parallel_workers|check_worker_status|list_worker_accounts|rollback_worker_changes|cancel_worker_task|wait_for_workers",
                    "hooks": [
                        {
                            "type": "command",
                            "command": f'"{python_executable}" -m gembridge.integrations.antigravity --hook-pre-tool',
                            "timeout": 5,
                        }
                    ],
                }
            ],
        }
    }


def _build_plugin_rules_md() -> str:
    return (
        "# GemBridge Delegation Rules (Model-Agnostic)\n\n"
        "These rules apply regardless of which host model is selected in Antigravity.\n"
        "- Offload heavy codebase recon, multi-file refactors, and repetitive coding work to "
        "Gemini Web workers via `delegate_to_gemini` or `delegate_parallel_workers`.\n"
        "- 默认保持 `execution_mode='chat'`（自动启用原生 Temporary Chat 无痕回收并大幅节省云端 microVM 额度）；"
        "仅在确需云端网页调研时显式传 `execution_mode='task'`。\n"
        "- 可根据任务体量传入 `expected_duration_s`（`60~1800` 秒），让后台巡检器自适应调度而不在活跃期浪费查询。\n"
        "- 等待委派结果时优先给 `delegate_to_gemini` 传 `wait_timeout_s`（默认推荐 `120`、上限 `600` 秒）"
        "或调用 `wait_for_workers`（`0ms` 事件驱动零 Token 阻塞等待，上限 `600` 秒），严禁高频轮询 `check_worker_status`。\n"
        "- Always verify the returned `<= 3 KB` Ground-Truth receipt (real pre/post SHA-256 "
        "deltas and exit codes) and run targeted local tests before accepting edits.\n"
        "- Use `rollback_worker_changes` with the snapshot ID if a delegated batch fails review.\n"
        "- 当委派任务异常卡住或跑飞时，调用 `cancel_worker_task` 立即终止止损，无需重启桌面进程。\n"
        "- 给委派任务推荐传入 `acceptance_command`（服务端客观验收命令，退出码非 0 会拒绝完结并返回报错）"
        "和 `scope_paths`（限定允许修改的路径前缀，启用并发写锁防冲突），避免模型自报完成或越界改动。\n"
    )


def _build_plugin_skill_md() -> str:
    return (
        "---\n"
        "name: gembridge-delegate\n"
        "description: Delegate bounded coding or recon tasks to isolated Gemini Web worker accounts via GemBridge Studio and verify the Ground-Truth receipt.\n"
        "---\n\n"
        "# GemBridge Delegation Skill\n\n"
        "Works identically with any user-selected Antigravity model and survives switching Google "
        "accounts inside Antigravity Desktop, IDE, or `agy` CLI.\n\n"
        "## Workflow\n"
        "1. Call `list_worker_accounts` to confirm the local GemBridge Hub is awake.\n"
        "2. Call `delegate_to_gemini` (single task) or `delegate_parallel_workers` (independent "
        "sub-tasks). Keep `execution_mode='chat'` by default (Temporary Chat + Fresh-Tab Baton Handoff); "
        "pass `execution_mode='task'` only when cloud web browsing is required, and optionally set "
        "`expected_duration_s` (`60~1800`) for large tasks.\n"
        "3. Wait for completion via `wait_timeout_s=120` (up to `600`) or `wait_for_workers(timeout_s=120..600)` "
        "for zero-token `0ms` event wakeup, rather than polling `check_worker_status`.\n"
        "4. Review changed files in the `<= 3 KB` Ground-Truth receipt, run targeted tests, "
        "or call `rollback_worker_changes` if needed.\n"
        "5. 当委派任务异常卡住时可调用 `cancel_worker_task` 立即终止止损。\n"
        "6. 委派时推荐同时传入 `acceptance_command`（自动验收命令，失败不结算收据）与 "
        "`scope_paths`（限定可写路径范围，并发任务互不踩踏）。\n"
    )


def merge_mcp_config(
    config_path: Path,
    server_entry: dict[str, Any],
    *,
    server_name: str = PLUGIN_NAME,
) -> Path | None:
    """Safely merge a single MCP server entry into mcp_config.json without clobbering others."""
    bak = _backup_once(config_path)
    data = _load_json_dict(config_path)
    servers = data.setdefault("mcpServers", {})
    if not isinstance(servers, dict):
        servers = {}
        data["mcpServers"] = servers
    servers[server_name] = server_entry
    _write_json_ascii(config_path, data)
    return bak


def merge_hooks_config(config_path: Path, hooks_patch: dict[str, Any]) -> Path | None:
    """Safely merge named hook groups at top level while preserving existing user groups."""
    bak = _backup_once(config_path)
    data = _load_json_dict(config_path)
    for group_name, group_spec in hooks_patch.items():
        if isinstance(group_spec, dict):
            data[group_name] = group_spec
    _write_json_ascii(config_path, data)
    return bak


def _is_junction(path: Path) -> bool:
    fn = getattr(path, "is_junction", None)
    return bool(fn and fn())


def ensure_plugin_junction(link: Path, target: Path) -> None:
    """Keep the standard Antigravity plugin path pointing at a custom directory."""
    with contextlib.suppress(OSError):
        if link.exists() and link.resolve() == target.resolve():
            return
    link.parent.mkdir(parents=True, exist_ok=True)
    if _is_junction(link) or link.exists() or link.is_symlink():
        if _is_junction(link):
            link.rmdir()
        elif link.is_symlink():
            link.unlink()
        elif link.is_dir() and not any(link.iterdir()):
            link.rmdir()
        elif (
            link.is_dir()
            and link.name == PLUGIN_NAME
            and (target / "plugin.json").is_file()
        ):
            stale = link.with_name(link.name + ".old-migrated")
            if stale.exists():
                return
            os.rename(link, stale)
        else:
            return
    if os.name == "nt":
        subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(target)],
            check=True,
            capture_output=True,
        )
    else:
        os.symlink(target, link, target_is_directory=True)


def install_antigravity_plugin(
    *,
    home_dir: Path | None = None,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    merge_cli_config: bool = True,
    platform_override: str | None = None,
    plugin_dir: Path | None = None,
) -> InstallReport:
    """Install the account-agnostic native GemBridge plugin for Antigravity & agy CLI."""
    paths = detect_antigravity_installations(
        home_dir=home_dir, platform_override=platform_override, plugin_dir=plugin_dir
    )
    py_exe = python_executable or sys.executable
    pdir = paths.plugin_dir
    pdir.mkdir(parents=True, exist_ok=True)
    report = InstallReport(plugin_dir=pdir)

    server_entry = build_stdio_server_entry(py_exe, hub_url=hub_url, hub_key=hub_key)
    hooks_cfg = _build_hooks_config(py_exe)

    plugin_manifest = {"name": PLUGIN_NAME}
    manifest_path = pdir / "plugin.json"
    _write_json_ascii(manifest_path, plugin_manifest)
    report.written_files.append(manifest_path)

    plugin_mcp = pdir / "mcp_config.json"
    _write_json_ascii(plugin_mcp, {"mcpServers": {PLUGIN_NAME: server_entry}})
    report.written_files.append(plugin_mcp)

    plugin_hooks = pdir / "hooks.json"
    _write_json_ascii(plugin_hooks, hooks_cfg)
    report.written_files.append(plugin_hooks)

    rules_path = pdir / "rules" / "AGENTS.md"
    rules_path.parent.mkdir(parents=True, exist_ok=True)
    rules_path.write_text(_build_plugin_rules_md(), encoding="utf-8")
    report.written_files.append(rules_path)

    skill_path = pdir / "skills" / "gembridge-delegate" / "SKILL.md"
    skill_path.parent.mkdir(parents=True, exist_ok=True)
    skill_path.write_text(_build_plugin_skill_md(), encoding="utf-8")
    report.written_files.append(skill_path)

    default_plugin_link = paths.config_dir / "plugins" / PLUGIN_NAME
    if home_dir is None and default_plugin_link != pdir:
        with contextlib.suppress(Exception):
            ensure_plugin_junction(default_plugin_link, pdir)

    global_mcp = paths.config_dir / "mcp_config.json"
    if global_mcp.is_file():
        bak = merge_mcp_config(global_mcp, server_entry)
        report.merged_configs.append(global_mcp)
        if bak:
            report.backups_created.append(bak)

    global_hooks = paths.config_dir / "hooks.json"
    if global_hooks.is_file():
        bak = merge_hooks_config(global_hooks, hooks_cfg)
        report.merged_configs.append(global_hooks)
        if bak:
            report.backups_created.append(bak)

    if merge_cli_config and (paths.cli_exists or paths.cli_dir.parent.exists()):
        cli_mcp = paths.cli_dir / "mcp_config.json"
        bak = merge_mcp_config(cli_mcp, server_entry)
        report.merged_configs.append(cli_mcp)
        if bak:
            report.backups_created.append(bak)

    return report


def uninstall_antigravity_plugin(
    *,
    home_dir: Path | None = None,
    restore_backup: bool = False,
    plugin_dir: Path | None = None,
) -> dict[str, list[str]]:
    """Cleanly remove GemBridge plugin files and entries while preserving user servers/hooks."""
    paths = detect_antigravity_installations(home_dir=home_dir, plugin_dir=plugin_dir)
    removed: list[str] = []
    restored: list[str] = []

    if paths.plugin_dir.is_dir():
        shutil.rmtree(paths.plugin_dir)
        removed.append(str(paths.plugin_dir))

    for cfg_path in (
        paths.config_dir / "mcp_config.json",
        paths.cli_dir / "mcp_config.json",
    ):
        bak = cfg_path.with_suffix(cfg_path.suffix + ".gembridge.bak")
        if restore_backup and bak.is_file():
            shutil.copy2(bak, cfg_path)
            bak.unlink(missing_ok=True)
            restored.append(str(cfg_path))
        elif cfg_path.is_file():
            data = _load_json_dict(cfg_path)
            servers = data.get("mcpServers")
            if isinstance(servers, dict) and PLUGIN_NAME in servers:
                servers.pop(PLUGIN_NAME, None)
                _write_json_ascii(cfg_path, data)
                removed.append(f"{cfg_path}#{PLUGIN_NAME}")

    hooks_path = paths.config_dir / "hooks.json"
    hooks_bak = hooks_path.with_suffix(hooks_path.suffix + ".gembridge.bak")
    if restore_backup and hooks_bak.is_file():
        shutil.copy2(hooks_bak, hooks_path)
        hooks_bak.unlink(missing_ok=True)
        restored.append(str(hooks_path))
    elif hooks_path.is_file():
        data = _load_json_dict(hooks_path)
        if PLUGIN_NAME in data:
            data.pop(PLUGIN_NAME, None)
            _write_json_ascii(hooks_path, data)
            removed.append(f"{hooks_path}#{PLUGIN_NAME}")

    return {"removed": removed, "restored": restored}


def _cli_main() -> int:
    if "--hook-pre-tool" in sys.argv:
        raw = sys.stdin.read().strip()
        payload = json.loads(raw) if raw else {}
        decision = evaluate_pre_tool_use_hook(payload)
        sys.stdout.write(json.dumps(decision, ensure_ascii=True) + "\n")
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_main())
