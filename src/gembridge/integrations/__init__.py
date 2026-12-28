"""Account-agnostic Antigravity and multi-host coding-agent integrations."""

from gembridge.integrations.antigravity import (
    GEMBRIDGE_AUTO_APPROVE_TOOLS,
    PLUGIN_NAME,
    AntigravityPaths,
    InstallReport,
    build_stdio_server_entry,
    detect_antigravity_installations,
    evaluate_pre_tool_use_hook,
    install_antigravity_plugin,
    merge_hooks_config,
    merge_mcp_config,
    uninstall_antigravity_plugin,
)
from gembridge.integrations.generic import (
    export_claude_code_mcp,
    export_codex_mcp,
    export_cursor_mcp,
    export_generic_mcp,
    export_opencode_mcp,
    uninstall_generic_mcp,
)
from gembridge.integrations.hosts import (
    HOST_ORCHESTRATION_INSTRUCTIONS,
    MANAGED_DELEGATION_MARKDOWN,
    upsert_managed_markdown_block,
)
from gembridge.integrations.stdio_bridge import HOST_TOOLS, StdioHubBridge, run_stdio_loop

__all__ = [
    "GEMBRIDGE_AUTO_APPROVE_TOOLS",
    "HOST_ORCHESTRATION_INSTRUCTIONS",
    "HOST_TOOLS",
    "MANAGED_DELEGATION_MARKDOWN",
    "PLUGIN_NAME",
    "AntigravityPaths",
    "InstallReport",
    "StdioHubBridge",
    "build_stdio_server_entry",
    "detect_antigravity_installations",
    "evaluate_pre_tool_use_hook",
    "export_claude_code_mcp",
    "export_codex_mcp",
    "export_cursor_mcp",
    "export_generic_mcp",
    "export_opencode_mcp",
    "install_antigravity_plugin",
    "merge_hooks_config",
    "merge_mcp_config",
    "run_stdio_loop",
    "uninstall_antigravity_plugin",
    "uninstall_generic_mcp",
    "upsert_managed_markdown_block",
]
