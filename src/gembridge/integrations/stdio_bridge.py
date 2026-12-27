"""Lightweight stdio MCP server forwarding host delegations to GemBridge Hub."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Awaitable, Callable
from typing import Any, TextIO

import httpx

from gembridge import __version__

MAX_HOST_WAIT_TIMEOUT_S = 600.0


def _load_local_hub_fallback() -> tuple[str | None, str | None]:
    """Read persisted local ConfigStore URL and hub_key as a self-healing fallback."""
    try:
        from gembridge.cli import _default_state_dir
        from gembridge.ui import ConfigStore

        cfg = ConfigStore(_default_state_dir()).load()
        return f"http://{cfg.listen_host}:{cfg.listen_port}", cfg.hub_key or ""
    except Exception:  # noqa: BLE001 - fallback must never crash stdio bridge startup
        return None, None


HOST_TOOLS: list[dict[str, Any]] = [
    {
        "name": "delegate_to_gemini",
        "description": (
            "Delegate a bounded coding, refactoring, or recon task to a Gemini Web worker "
            "through GemBridge Studio. Defaults to execution_mode='chat' (Temporary Chat, "
            "saves Google cloud microVM quota); pass 'task' only when cloud web research is required."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "title": {"type": "string"},
                "instructions": {"type": "string"},
                "backend_id": {"type": "string"},
                "project_id": {"type": "string", "default": "default"},
                "context_files": {"type": "array", "items": {"type": "string"}},
                "task_weight": {"type": "string", "enum": ["fast", "deep"], "default": "deep"},
                "execution_mode": {
                    "type": "string",
                    "enum": ["chat", "task"],
                    "default": "chat",
                    "description": "Default 'chat' uses Temporary Chat to save cloud VM quota; use 'task' only for cloud web browsing/research.",
                },
                "expected_duration_s": {
                    "type": "number",
                    "minimum": 60,
                    "maximum": 1800,
                    "description": "Optional estimated task duration in seconds (60-1800) for adaptive supervision pacing.",
                },
                "max_turns": {"type": "integer", "minimum": 1, "maximum": 50, "default": 12},
                "acceptance_command": {"type": "string"},
                "scope_paths": {"type": "array", "items": {"type": "string"}},
                "wait_timeout_s": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 600,
                    "default": 0,
                    "description": "If > 0, block locally with zero token cost up to wait_timeout_s (max 600s) and return the receipt once completed.",
                },
            },
            "required": ["instructions"],
        },
        "annotations": {
            "title": "Delegate Task to Gemini Worker",
            "readOnlyHint": False,
            "destructiveHint": False,
            "idempotentHint": False,
            "openWorldHint": False,
        },
    },
    {
        "name": "delegate_parallel_workers",
        "description": (
            "Fan out multiple independent sub-tasks across logged-in Gemini Web "
            "worker accounts (or up to 5 concurrent tabs on 1 account when unlocked)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "project_id": {"type": "string", "default": "default"},
                "backend_id": {"type": "string"},
                "execution_mode": {"type": "string", "enum": ["chat", "task"], "default": "chat"},
                "expected_duration_s": {"type": "number", "minimum": 60, "maximum": 1800},
                "wait_timeout_s": {"type": "number", "minimum": 0, "maximum": 600, "default": 0},
                "tasks": {
                    "type": "array",
                    "minItems": 1,
                    "items": {
                        "type": "object",
                        "properties": {
                            "title": {"type": "string"},
                            "instructions": {"type": "string"},
                            "context_files": {"type": "array", "items": {"type": "string"}},
                            "task_weight": {"type": "string", "enum": ["fast", "deep"]},
                            "execution_mode": {"type": "string", "enum": ["chat", "task"]},
                            "expected_duration_s": {"type": "number", "minimum": 60, "maximum": 1800},
                            "acceptance_command": {"type": "string"},
                            "scope_paths": {"type": "array", "items": {"type": "string"}},
                        },
                        "required": ["instructions"],
                    },
                },
            },
            "required": ["tasks"],
        },
        "annotations": {
            "title": "Delegate Parallel Gemini Workers",
            "readOnlyHint": False,
            "destructiveHint": False,
            "idempotentHint": False,
            "openWorldHint": False,
        },
    },
    {
        "name": "check_worker_status",
        "description": "Check a delegated worker task or mission and return its <= 3 KB Ground-Truth receipt.",
        "inputSchema": {
            "type": "object",
            "properties": {"task_id": {"type": "string"}},
            "required": ["task_id"],
        },
        "annotations": {
            "title": "Check Worker Status",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "list_worker_accounts",
        "description": "List configured Gemini worker accounts and active GemBridge hub health.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        "annotations": {
            "title": "List Worker Accounts",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "rollback_worker_changes",
        "description": "Atomically rollback a CAS snapshot created by a Gemini worker changeset.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "snapshot_id": {"type": "string"},
                "backend_id": {"type": "string"},
            },
            "required": ["snapshot_id"],
        },
        "annotations": {
            "title": "Rollback Worker Changes",
            "readOnlyHint": False,
            "destructiveHint": True,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "cancel_worker_task",
        "description": (
            "Cancel a stuck or runaway delegated Gemini worker task immediately "
            "without restarting the desktop app."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "reason": {"type": "string", "default": ""},
            },
            "required": ["task_id"],
        },
        "annotations": {
            "title": "Cancel Worker Task",
            "readOnlyHint": False,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "wait_for_workers",
        "description": (
            "Block locally with zero token cost (0ms event wake) until worker tasks finish "
            "or timeout_s (default 120s, max 600s) expires; returns <= 3 KB Ground-Truth receipts."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_ids": {
                    "type": "array",
                    "minItems": 1,
                    "items": {"type": "string"},
                },
                "timeout_s": {"type": "number", "minimum": 1, "maximum": 600, "default": 120},
            },
            "required": ["task_ids"],
        },
        "annotations": {
            "title": "Wait For Workers",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
]


class StdioHubBridge:
    """Forwards host-agent stdio MCP tool calls to local GemBridge Hub (trust_env=False)."""

    def __init__(
        self,
        hub_url: str | None = None,
        *,
        hub_key: str | None = None,
        timeout_s: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        env_url = os.environ.get("GEMBRIDGE_HUB_URL", "").strip()
        env_key = os.environ.get("GEMBRIDGE_HUB_KEY", "")
        fb_url: str | None = None
        fb_key: str | None = None
        if (not hub_url and not env_url) or (hub_key is None and not env_key):
            fb_url, fb_key = _load_local_hub_fallback()
        self.hub_url = (hub_url or env_url or fb_url or "http://127.0.0.1:18765").rstrip("/")
        if hub_key is not None:
            self.hub_key = hub_key
        else:
            self.hub_key = env_key or fb_key or ""
        self.timeout_s = timeout_s
        self._transport = transport

    def _endpoint(self) -> str:
        if self.hub_key:
            return f"/mcp/hub/{self.hub_key}"
        return "/mcp/hub"

    def _auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.hub_key}"} if self.hub_key else {}

    def _apply_local_fallback(self) -> bool:
        fb_url, fb_key = _load_local_hub_fallback()
        if not fb_url and not fb_key:
            return False
        if fb_url:
            self.hub_url = fb_url.rstrip("/")
        if fb_key is not None:
            self.hub_key = fb_key
        return True

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.hub_url,
            timeout=self.timeout_s,
            trust_env=False,
            transport=self._transport,
        )

    async def _with_local_heal(self, operation: Callable[[], Awaitable[Any]]) -> Any:
        """Run local HTTP op; on ConnectError or HTTP 401 refresh URL/key from ConfigStore once."""
        last_err: Exception | None = None
        for attempt in range(2):
            err: Exception | None = None
            out: Any = None
            try:
                out = await operation()
            except (httpx.ConnectError, httpx.HTTPStatusError) as exc:
                err = exc
            if err is not None:
                last_err = err
                is_401 = isinstance(err, httpx.HTTPStatusError) and err.response.status_code == 401
                can_retry = attempt == 0 and self._transport is None and (
                    isinstance(err, httpx.ConnectError) or is_401
                )
                if can_retry and self._apply_local_fallback():
                    continue
                raise err
            return out
        if last_err is not None:
            raise last_err
        raise RuntimeError("Local hub request failed without response.")

    async def _call_hub_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }

        async def _op() -> dict[str, Any]:
            async with self._client() as client:
                resp = await client.post(self._endpoint(), json=payload, headers=self._auth_headers())
                resp.raise_for_status()
            data = resp.json()
            if "error" in data:
                raise RuntimeError(str(data["error"]))
            result = data.get("result") or {}
            if result.get("isError"):
                content = result.get("content") or []
                msg = content[0].get("text", "Hub tool error") if content else "Hub tool error"
                raise RuntimeError(str(msg))
            if isinstance(result.get("structuredContent"), dict):
                return dict(result["structuredContent"])
            content = result.get("content") or []
            if content and content[0].get("type") == "text":
                try:
                    parsed = json.loads(content[0].get("text") or "")
                    if isinstance(parsed, dict):
                        return parsed
                except json.JSONDecodeError:
                    pass
            return dict(result)

        return await self._with_local_heal(_op)

    async def _wait_workers(self, task_ids: list[str], timeout_s: float) -> dict[str, Any]:
        """POST /api/tasks/wait with HTTP timeout dynamically extended past timeout_s."""
        ids = [str(x) for x in task_ids if str(x).strip()]
        if not ids:
            raise ValueError("task_ids must be non-empty.")
        ts = min(MAX_HOST_WAIT_TIMEOUT_S, max(0.0, float(timeout_s)))
        http_timeout = max(float(self.timeout_s), ts + 15.0)

        async def _op_wait() -> dict[str, Any]:
            async with self._client() as client:
                resp = await client.post(
                    "/api/tasks/wait",
                    json={"task_ids": ids, "timeout_s": ts},
                    headers=self._auth_headers(),
                    timeout=http_timeout,
                )
                resp.raise_for_status()
                return dict(resp.json())

        return await self._with_local_heal(_op_wait)

    async def handle_tool_call(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = dict(arguments or {})
        if name == "delegate_to_gemini":
            sub_args = dict(args)
            wait_timeout_s = float(sub_args.pop("wait_timeout_s", 0) or 0)
            res = await self._call_hub_tool("dispatch_autonomous_mission", sub_args)
            if (
                wait_timeout_s > 0
                and res.get("status") != "quota_exhausted"
                and not res.get("fallback_to_host")
            ):
                tid_val = res.get("task_id") or res.get("mission_id")
                if tid_val:
                    wait_res = await self._wait_workers(
                        [str(tid_val)], min(MAX_HOST_WAIT_TIMEOUT_S, wait_timeout_s)
                    )
                    merged = dict(res)
                    merged["wait"] = wait_res
                    merged["all_done"] = wait_res["all_done"]
                    merged["tasks"] = wait_res["tasks"]
                    if wait_res["tasks"] and wait_res["tasks"][0].get("receipt") is not None:
                        merged["receipt"] = wait_res["tasks"][0]["receipt"]
                    return merged
            return res
        if name == "delegate_parallel_workers":
            project_id = str(args.get("project_id") or "default")
            backend_id = args.get("backend_id")
            default_mode = args.get("execution_mode", "chat")
            default_dur = args.get("expected_duration_s")
            wait_timeout_s = float(args.get("wait_timeout_s", 0) or 0)
            results = []
            task_ids: list[str] = []
            for item in args.get("tasks") or []:
                sub_args = dict(item)
                sub_args.setdefault("project_id", project_id)
                sub_args.setdefault("execution_mode", default_mode)
                if default_dur is not None and "expected_duration_s" not in sub_args:
                    sub_args["expected_duration_s"] = default_dur
                if backend_id and "backend_id" not in sub_args:
                    sub_args["backend_id"] = backend_id
                one = await self._call_hub_tool("dispatch_autonomous_mission", sub_args)
                results.append(one)
                if (
                    one.get("status") != "quota_exhausted"
                    and not one.get("fallback_to_host")
                    and one.get("task_id")
                ):
                    task_ids.append(str(one["task_id"]))
            out: dict[str, Any] = {
                "project_id": project_id,
                "dispatched": results,
                "count": len(results),
            }
            if wait_timeout_s > 0 and task_ids:
                wait_res = await self._wait_workers(
                    task_ids, min(MAX_HOST_WAIT_TIMEOUT_S, wait_timeout_s)
                )
                out["wait"] = wait_res
                out["all_done"] = wait_res["all_done"]
                out["tasks"] = wait_res["tasks"]
            return out
        if name == "wait_for_workers":
            raw_ids = args.get("task_ids")
            if not isinstance(raw_ids, list) or not raw_ids:
                raise ValueError("wait_for_workers requires non-empty task_ids.")
            try:
                timeout_s = float(args.get("timeout_s") or 120)
            except (TypeError, ValueError):
                timeout_s = 120.0
            timeout_s = min(MAX_HOST_WAIT_TIMEOUT_S, max(1.0, timeout_s))
            return await self._wait_workers([str(x) for x in raw_ids], timeout_s)
        if name == "check_worker_status":
            return await self._call_hub_tool("get_task_status", {"task_id": str(args["task_id"])})
        if name == "list_worker_accounts":
            async def _op_accounts() -> dict[str, Any]:
                async with self._client() as client:
                    hr = await client.get("/health", headers=self._auth_headers())
                    hr.raise_for_status()
                    health = hr.json()
                    acct_resp = await client.get("/api/accounts", headers=self._auth_headers())
                    accounts = acct_resp.json() if acct_resp.status_code == 200 else []
                return {"health": health, "accounts": accounts}

            return await self._with_local_heal(_op_accounts)
        if name == "rollback_worker_changes":
            return await self._call_hub_tool("rollback_changeset", args)
        if name == "cancel_worker_task":
            task_id = str(args.get("task_id") or "").strip()
            if not task_id:
                raise ValueError("cancel_worker_task requires 'task_id'.")
            from urllib.parse import quote

            async def _op_cancel() -> dict[str, Any]:
                async with self._client() as client:
                    resp = await client.post(
                        f"/api/tasks/{quote(task_id, safe='')}/cancel",
                        json={"reason": str(args.get("reason") or "")},
                        headers=self._auth_headers(),
                    )
                    resp.raise_for_status()
                    return dict(resp.json())

            return await self._with_local_heal(_op_cancel)
        raise ValueError(f"Unknown stdio bridge tool: {name}")

    async def handle_message(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}
        method = msg.get("method")
        if "id" not in msg or method == "notifications/initialized":
            return None
        req_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": str(params.get("protocolVersion") or "2025-11-25"),
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "gembridge-stdio", "version": __version__},
                },
            }
        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": HOST_TOOLS}}
        if method == "tools/call":
            try:
                out = await self.handle_tool_call(
                    str(params.get("name") or ""),
                    params.get("arguments") or {},
                )
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False)}],
                        "structuredContent": out,
                        "isError": False,
                    },
                }
            except Exception as exc:  # noqa: BLE001 - expose errors via MCP isError
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": str(exc)}],
                        "isError": True,
                    },
                }
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }


async def run_stdio_loop(
    bridge: StdioHubBridge,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
) -> None:
    """Process newline-delimited JSON-RPC messages over stdio."""
    in_stream = stdin if stdin is not None else sys.stdin
    out_stream = stdout if stdout is not None else sys.stdout
    for raw_line in in_stream:
        line = raw_line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            err = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}
            out_stream.write(json.dumps(err, ensure_ascii=True) + "\n")
            out_stream.flush()
            continue
        resp = await bridge.handle_message(msg)
        if resp is not None:
            out_stream.write(json.dumps(resp, ensure_ascii=True) + "\n")
            out_stream.flush()


def main() -> int:
    asyncio.run(run_stdio_loop(StdioHubBridge()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
