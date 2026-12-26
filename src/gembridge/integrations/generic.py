"""One-click MCP config exporters for Cursor, Claude Code, and custom project dirs."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

from gembridge.integrations.antigravity import (
    PLUGIN_NAME,
    _load_json_dict,
    _write_json_ascii,
    build_stdio_server_entry,
    merge_mcp_config,
)


def export_cursor_mcp(
    project_dir: str | Path,
    *,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Merge GemBridge stdio MCP server into `<project_dir>/.cursor/mcp.json`."""
    target = Path(project_dir) / ".cursor" / "mcp.json"
    entry = build_stdio_server_entry(
        python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
    )
    merge_mcp_config(target, entry, server_name=server_name)
    return target


def export_claude_code_mcp(
    project_dir: str | Path,
    *,
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Merge GemBridge stdio MCP server into `<project_dir>/.mcp.json`."""
    target = Path(project_dir) / ".mcp.json"
    entry = build_stdio_server_entry(
        python_executable or sys.executable,
        hub_url=hub_url,
        hub_key=hub_key,
    )
    merge_mcp_config(target, entry, server_name=server_name)
    return target


def export_generic_mcp(
    target_dir: str | Path,
    *,
    filename: str = "mcp.json",
    python_executable: str | None = None,
    hub_url: str = "http://127.0.0.1:18765",
    hub_key: str = "",
    server_name: str = PLUGIN_NAME,
) -> Path:
    """Merge GemBridge stdio MCP server into any user-selected directory."""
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
    """Cleanly remove GemBridge entry from a Cursor/Claude/custom MCP JSON file."""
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
