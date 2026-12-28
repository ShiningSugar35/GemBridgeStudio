"""Cross-host zero-prompt orchestration instructions and idempotent config exporters."""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

MANAGED_BLOCK_START = "<!-- GEMBRIDGE:START -->"
MANAGED_BLOCK_END = "<!-- GEMBRIDGE:END -->"

HOST_ORCHESTRATION_INSTRUCTIONS = (
    "你已连接 GemBridge 多账号子 Agent 编排器，你的角色是【主控架构师与验收官】。"
    "遇到多文件编码、测试编写、Bug 修复、代码库调研或并行模块开发时，无需用户提醒，"
    "优先调用 delegate_to_gemini 或 delegate_parallel_workers（省略 execution_mode 默认 'auto' 零 Token 分流，"
    "省略 wait_timeout_s 默认零轮询阻塞等待并直接拿回 <=3KB Ground-Truth 验收回执，严禁循环轮询 check_worker_status）。"
    "仅在单文件 <20 行微改或回执标记 [NEEDS_HOST_TAKEOVER] / fallback_to_host=true 时亲自修改代码。"
)

MANAGED_DELEGATION_MARKDOWN = (
    f"{MANAGED_BLOCK_START}\n"
    "## GemBridge Autonomous Orchestration Contract\n"
    "- **Role**: Act as Lead Architect & Verifier. Offload multi-file coding, testing, refactors, "
    "and parallel subtasks automatically via `delegate_to_gemini` or `delegate_parallel_workers` "
    "without waiting for the user to mention GemBridge.\n"
    "- **Zero-Token Smart Routing & Blocking Wait**: Omit `execution_mode` (defaults to `'auto'`: "
    "standard `/app` Chat + High reasoning + automatic whitelist chat cleanup for local code/tests, "
    "cloud Tasks VM only for real external web/large >=15m missions) and omit `wait_timeout_s` "
    "(blocks via zero-CPU event wakeup: 300s `chat` / 10800s `task`, returning `<= 3 KB` SHA-256 "
    "Ground-Truth receipts). **NEVER** poll `check_worker_status` in a loop.\n"
    "- **Direct Host Edit Threshold**: Edit directly ONLY for single-file `< 20` line micro-fixes "
    "or when a receipt returns `[NEEDS_HOST_TAKEOVER]` / `fallback_to_host=true`.\n"
    f"{MANAGED_BLOCK_END}\n"
)


def detect_host_environment(
    client_info: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
) -> str:
    """Deterministically fingerprint the active Pipeline-1 Host Agent in <0.05ms (0 tokens)."""
    if isinstance(client_info, Mapping):
        ident = f"{client_info.get('name') or ''} {client_info.get('title') or ''}".strip().lower()
        if any(k in ident for k in ("antigravity", "agy", "project-idx")):
            return "antigravity"
        if any(k in ident for k in ("codex", "chatgpt", "openai")):
            return "chatgpt_codex"
        if "claude" in ident:
            return "claude_code"
        if "opencode" in ident:
            return "opencode"
        if "cursor" in ident:
            return "cursor"

    env = os.environ if environ is None else environ
    if any(env.get(k) for k in ("ANTIGRAVITY_CLI", "AGY_SESSION", "AGY_HOME")):
        return "antigravity_cli"
    if any(env.get(k) for k in ("ANTIGRAVITY_AGENT", "ANTIGRAVITY_HOME", "ANTIGRAVITY_PID")):
        return "antigravity"
    if any(
        env.get(k)
        for k in (
            "CODEX_HOME",
            "CODEX_CLI_PATH",
            "CODEX_WINDOWS_REGISTERED_CORE",
            "CODEX_SANDBOX",
        )
    ):
        return "chatgpt_codex"
    if any(env.get(k) for k in ("CLAUDE_CODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_PROJECT_DIR")):
        return "claude_code"
    if any(env.get(k) for k in ("OPENCODE", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR")):
        return "opencode"
    if any(env.get(k) for k in ("CURSOR_TRACE_ID", "CURSOR_SESSION_ID")):
        return "cursor"
    return "mcp_host"


def build_host_instructions(host_env: str = "mcp_host") -> str:
    tag = (host_env or "mcp_host").strip()
    return f"[自动识别环境: 管道1 宿主主控 ({tag})] {HOST_ORCHESTRATION_INSTRUCTIONS}"


def atomic_write_utf8(path: Path, text: str) -> None:
    """Write UTF-8 text atomically via Write-Temp-Fsync-Replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".gb_cfg_", dir=str(path.parent))
    raw = text.encode("utf-8")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def atomic_write_json(path: Path, data: dict[str, Any], *, ascii_only: bool = True) -> None:
    text = json.dumps(data, indent=2, ensure_ascii=ascii_only) + "\n"
    atomic_write_utf8(path, text)


def upsert_managed_markdown_block(path: Path, block: str = MANAGED_DELEGATION_MARKDOWN) -> Path:
    """Idempotently insert or replace the GEMBRIDGE managed block in AGENTS.md / CLAUDE.md."""
    clean_block = block.strip() + "\n"
    if not path.is_file():
        atomic_write_utf8(path, clean_block)
        return path
    existing = path.read_text(encoding="utf-8", errors="replace")
    pattern = re.compile(
        re.escape(MANAGED_BLOCK_START) + r".*?" + re.escape(MANAGED_BLOCK_END) + r"\n?",
        re.DOTALL,
    )
    if pattern.search(existing):
        updated = pattern.sub(clean_block, existing, count=1)
    else:
        sep = "" if (not existing or existing.endswith("\n\n")) else ("\n" if existing.endswith("\n") else "\n\n")
        updated = existing + sep + clean_block
    if updated != existing:
        atomic_write_utf8(path, updated)
    return path


def _toml_quote(val: str) -> str:
    escaped = val.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def merge_codex_toml_section(
    config_path: Path,
    *,
    python_executable: str,
    hub_url: str,
    hub_key: str = "",
    server_name: str = "gembridge",
) -> Path:
    """Idempotently merge `[mcp_servers.<server_name>]` (+ `.env`) into Codex `config.toml`."""
    sec_main = f"mcp_servers.{server_name}"
    sec_env = f"mcp_servers.{server_name}.env"
    block_lines = [
        f"[{sec_main}]",
        f"command = {_toml_quote(python_executable)}",
        'args = ["-X", "utf8", "-m", "gembridge.integrations.stdio_bridge"]',
        "startup_timeout_sec = 30",
        "tool_timeout_sec = 10800",
        "",
        f"[{sec_env}]",
        f"GEMBRIDGE_HUB_URL = {_toml_quote(hub_url)}",
        'PYTHONUTF8 = "1"',
    ]
    if hub_key:
        block_lines.append(f"GEMBRIDGE_HUB_KEY = {_toml_quote(hub_key)}")
    new_section = "\n".join(block_lines) + "\n"

    existing = config_path.read_text(encoding="utf-8", errors="replace") if config_path.is_file() else ""
    out_lines: list[str] = []
    skip = False
    header_re = re.compile(r"^\s*\[([^\]]+)\]\s*(?:#.*)?$")
    for line in existing.splitlines():
        m = header_re.match(line)
        if m:
            table_name = m.group(1).strip()
            if table_name == sec_main or table_name.startswith(f"{sec_main}."):
                skip = True
                continue
            skip = False
        if not skip:
            out_lines.append(line)

    while out_lines and not out_lines[-1].strip():
        out_lines.pop()
    prefix = ("\n".join(out_lines) + "\n\n") if out_lines else ""
    atomic_write_utf8(config_path, prefix + new_section)
    return config_path
