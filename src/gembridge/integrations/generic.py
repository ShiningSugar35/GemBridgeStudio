"""One-click MCP & zero-prompt orchestration exporters for Codex, Claude Code, OpenCode, and Cursor."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path
from typing import Any

from gembridge.integrations.antigravity import (
    PLUGIN_NAME,
    _load_json_dict,
    _write_json_ascii,
    build_stdio_server_entry,
    merge_mcp_config,
)
from gembridge.integrations.hosts import (
    MANAGED_DELEGATION_MARKDOWN,
    atomic_write_json,
    atomic_write_utf8,
    merge_codex_toml_section,
    upsert_managed_markdown_block,
)


def export_cursor_mcp(
    project_dir: str | Path,
    *,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Merge GemBridge stdio MCP into `<project_dir>/.cursor/mcp.json` and `.cursor/rules/gembridge.mdc`."""
    pdir = Path(project_dir)
    target = pdir / ".cursor" / "mcp.json"
    entry = build_stdio_server_entry(
        python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
    )
    merge_mcp_config(target, entry, server_name=server_name)
    mdc_path = pdir / ".cursor" / "rules" / "gembridge.mdc"
    mdc_text = (
        "---\n"
        "description: GemBridge zero-prompt multi-account Gemini Worker orchestration rules\n"
        "alwaysApply: true\n"
        "---\n\n"
        f"{MANAGED_DELEGATION_MARKDOWN}"
    )
    atomic_write_utf8(mdc_path, mdc_text)
    return target


def export_claude_code_mcp(
    project_dir: str | Path | None = None,
    *,
    home_dir: str | Path | None = None,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Configure Claude Code MCP, `mcp__gembridge__*` allowlist, and `CLAUDE.md` rules."""
    home = Path(home_dir) if home_dir is not None else Path.home()
    entry = build_stdio_server_entry(
        python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
    )
    if project_dir is not None and str(project_dir).strip():
        base = Path(project_dir)
        mcp_target = base / ".mcp.json"
        settings_path = base / ".claude" / "settings.local.json"
        rules_md = base / "CLAUDE.md"
    else:
        mcp_target = home / ".claude.json"
        settings_path = home / ".claude" / "settings.local.json"
        rules_md = home / ".claude" / "CLAUDE.md"

    merge_mcp_config(mcp_target, entry, server_name=server_name)

    settings = _load_json_dict(settings_path)
    perms = settings.setdefault("permissions", {})
    if not isinstance(perms, dict):
        perms = {}
        settings["permissions"] = perms
    allow = perms.setdefault("allow", [])
    if not isinstance(allow, list):
        allow = []
        perms["allow"] = allow
    wildcard = f"mcp__{server_name}__*"
    if wildcard not in allow:
        allow.append(wildcard)
    atomic_write_json(settings_path, settings, ascii_only=True)
    upsert_managed_markdown_block(rules_md)
    return mcp_target


def export_codex_mcp(
    project_dir: str | Path | None = None,
    *,
    home_dir: str | Path | None = None,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Idempotently merge `[mcp_servers.gembridge]` (`tool_timeout_sec=10800`) into `~/.codex/config.toml` + `AGENTS.md`."""
    home = Path(home_dir) if home_dir is not None else Path.home()
    codex_dir = home / ".codex"
    config_toml = codex_dir / "config.toml"
    merge_codex_toml_section(
        config_toml,
        python_executable=python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
        server_name=server_name,
    )
    upsert_managed_markdown_block(codex_dir / "AGENTS.md")
    if project_dir is not None and str(project_dir).strip():
        upsert_managed_markdown_block(Path(project_dir) / "AGENTS.md")
    return config_toml


def export_opencode_mcp(
    project_dir: str | Path | None = None,
    *,
    home_dir: str | Path | None = None,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Write OpenCode V2 `mcp.servers.gembridge` (`codemode: false`, `execution: 10800000`) + `AGENTS.md`."""
    home = Path(home_dir) if home_dir is not None else Path.home()
    py_exe = python_executable or sys.executable
    if project_dir is not None and str(project_dir).strip():
        base = Path(project_dir)
        cfg_path = base / "opencode.json"
        agents_md = base / "AGENTS.md"
    else:
        cfg_dir = home / ".config" / "opencode"
        cfg_path = cfg_dir / "opencode.json"
        agents_md = cfg_dir / "AGENTS.md"

    data = _load_json_dict(cfg_path)
    mcp_obj = data.setdefault("mcp", {})
    if not isinstance(mcp_obj, dict):
        mcp_obj = {}
        data["mcp"] = mcp_obj
    servers = mcp_obj.setdefault("servers", {})
    if not isinstance(servers, dict):
        servers = {}
        mcp_obj["servers"] = servers

    env: dict[str, str] = {"GEMBRIDGE_HUB_URL": hub_url, "PYTHONUTF8": "1"}
    if hub_key:
        env["GEMBRIDGE_HUB_KEY"] = hub_key
    server_spec: dict[str, Any] = {
        "type": "local",
        "command": py_exe,
        "args": ["-X", "utf8", "-m", "gembridge.integrations.stdio_bridge"],
        "env": env,
        "enabled": True,
        "codemode": False,
        "timeout": {"connect": 30000, "execution": 10800000},
    }
    servers[server_name] = server_spec
    atomic_write_json(cfg_path, data, ascii_only=True)
    upsert_managed_markdown_block(agents_md)
    return cfg_path


def export_generic_mcp(
    target_dir: str | Path,
    *,
    filename: str = "mcp.json",
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    target = Path(target_dir) / filename
    entry = build_stdio_server_entry(
        python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
    )
    merge_mcp_config(target, entry, server_name=server_name)
    return target


def uninstall_generic_mcp(
    config_path: str | Path,
    *,
    server_name: str = PLUGIN_NAME,
    restore_backup: bool = False,
) -> bool:
    path = Path(config_path)
    bak = path.with_suffix(path.suffix + ".gembridge.bak")
    if restore_backup and bak.is_file():
        shutil.copy2(bak, path)
        bak.unlink(missing_ok=True)
        return True
    if not path.is_file():
        return False
    data = _load_json_dict(path)
    servers = data.get("mcpServers")
    if not isinstance(servers, dict) or server_name not in servers:
        return False
    servers.pop(server_name, None)
    if not servers and len(data) == 1:
        path.unlink(missing_ok=True)
    else:
        _write_json_ascii(path, data)
    return True
