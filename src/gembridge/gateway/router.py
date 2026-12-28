"""Zero-token (<0.1ms) chat/task execution mode classifier and adaptive wait defaults."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any, Literal

MAX_HOST_WAIT_TIMEOUT_S = 10800.0
DEFAULT_CHAT_WAIT_TIMEOUT_S = 300.0
DEFAULT_TASK_WAIT_TIMEOUT_S = 10800.0

_URL_RE = re.compile(r"https?://([A-Za-z0-9.\-\[\]:]+)", re.IGNORECASE)
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "[::1]", "::1"})
_URL_PRE_NEG_RE = re.compile(
    r"(?:禁止|严禁|切勿|不得|无需|不要|勿|不|no|never|without|do\s+not|don't)\s*"
    r"(?:访问|连接|打开|请求|抓取|浏览|联网|外网)?\s*$",
    re.IGNORECASE,
)
_NEGATED_WEB_SPAN_RE = re.compile(
    r"(?:禁止|严禁|切勿|不得|无需|不要|勿|不|no|never|without|do\s+not|don't)\s*"
    r"(?:使用|进行|调用|开启|访问|查阅|依赖)?\s*"
    r"(?:外网搜索|联网搜索|上网搜索|查阅在线(?:官方)?文档|在线(?:官方)?文档|网页抓取|爬虫抓取|"
    r"云端浏览器|浏览器验证|外网|联网|上网|网络|搜索|网页|浏览器|"
    r"web\s*search|internet|online(?:\s+docs)?|brows(?:e|ing|er))",
    re.IGNORECASE,
)
_POSITIVE_WEB_INTENT_RE = re.compile(
    r"(?:外网搜索|联网搜索|上网搜索|搜索外网|访问外网|查阅在线(?:官方)?文档|在线官方文档|"
    r"网页抓取|爬虫抓取|网页爬取|云端浏览器|浏览器验证|外网调研|联网调研|"
    r"search\s+the\s+web|web\s+search|online\s+official\s+docs|"
    r"browse\s+(?:the\s+)?(?:web|online|internet|official\s+docs)|"
    r"fetch\s+online\s+docs|scrape\s+web(?:page|site))",
    re.IGNORECASE,
)


def _is_local_host(host_port: str) -> bool:
    host = host_port.strip().lower()
    if host.startswith("[") and "]" in host:
        host = host[: host.index("]") + 1]
    elif ":" in host:
        host = host.split(":", 1)[0]
    if host in _LOCAL_HOSTS:
        return True
    return host.endswith((".local", ".localhost")) or host.startswith("127.")


def classify_execution_mode(
    capsule_or_args: Any = None,
    *,
    execution_mode: str | None = None,
    instructions: str = "",
    title: str = "",
    expected_duration_s: float | None = None,
    scope_paths: list[str] | None = None,
    context_files: list[str] | None = None,
) -> Literal["chat", "task"]:
    """Deterministically route to 'chat' or 'task' in <0.1ms with zero LLM tokens."""
    if capsule_or_args is not None:
        if isinstance(capsule_or_args, dict):
            raw_mode = execution_mode or capsule_or_args.get("execution_mode")
            instructions = str(capsule_or_args.get("instructions") or instructions or "")
            title = str(capsule_or_args.get("title") or title or "")
            exp = (
                expected_duration_s
                if expected_duration_s is not None
                else capsule_or_args.get("expected_duration_s")
            )
            scopes = (
                scope_paths
                if scope_paths is not None
                else list(capsule_or_args.get("scope_paths") or [])
            )
            ctx = (
                context_files
                if context_files is not None
                else list(capsule_or_args.get("context_files") or [])
            )
        else:
            raw_mode = execution_mode or getattr(capsule_or_args, "execution_mode", None)
            instructions = str(getattr(capsule_or_args, "instructions", "") or instructions or "")
            title = str(getattr(capsule_or_args, "title", "") or title or "")
            exp = (
                expected_duration_s
                if expected_duration_s is not None
                else getattr(capsule_or_args, "expected_duration_s", None)
            )
            scopes = (
                scope_paths
                if scope_paths is not None
                else list(getattr(capsule_or_args, "scope_paths", None) or [])
            )
            ctx = (
                context_files
                if context_files is not None
                else list(getattr(capsule_or_args, "context_files", None) or [])
            )
    else:
        raw_mode = execution_mode
        exp = expected_duration_s
        scopes = list(scope_paths or [])
        ctx = list(context_files or [])

    norm_mode = str(raw_mode or "auto").strip().lower()
    if norm_mode == "chat":
        return "chat"
    if norm_mode == "task":
        return "task"

    # Rule 2: Ultra-long or multi-module large autonomous mission
    if exp is not None:
        try:
            if float(exp) >= 900.0:
                return "task"
        except (TypeError, ValueError):
            pass
    if len(scopes) >= 6 or len(ctx) >= 10:
        return "task"

    # Rule 1: External HTTP(S) URL or explicit non-negated external web / cloud browser intent
    blob = f"{title}\n{instructions}"
    for match in _URL_RE.finditer(blob):
        host_port = match.group(1)
        if _is_local_host(host_port):
            continue
        prefix = blob[max(0, match.start() - 24) : match.start()]
        if _URL_PRE_NEG_RE.search(prefix):
            continue
        return "task"

    scrubbed = _NEGATED_WEB_SPAN_RE.sub(" ", blob)
    if _POSITIVE_WEB_INTENT_RE.search(scrubbed):
        return "task"

    return "chat"


def resolve_wait_timeout_s(
    explicit_timeout: float | None,
    modes: Iterable[str] = ("chat",),
) -> float:
    """Resolve adaptive wait timeout: explicit 0 stays non-blocking; None -> chat=300, task=10800."""
    if explicit_timeout is not None:
        val = float(explicit_timeout)
        if val <= 0.0:
            return 0.0
        return min(MAX_HOST_WAIT_TIMEOUT_S, val)
    norm_modes = {str(m or "chat").strip().lower() for m in modes}
    if "task" in norm_modes:
        return DEFAULT_TASK_WAIT_TIMEOUT_S
    return DEFAULT_CHAT_WAIT_TIMEOUT_S
