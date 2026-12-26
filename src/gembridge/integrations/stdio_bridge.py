"""Lightweight stdio MCP server forwarding host delegations to GemBridge Hub."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import Any, TextIO

import httpx

from gembridge import __version__

HOST_TOOLS: list[dict[str, Any]] = [
    {
        "name": "delegate_to_gemini",
        "description": (
            "Delegate a bounded coding, refactoring, or recon task to a Gemini Web worker "
            "through GemBridge Studio. Returns a task_id/mission_id immediately so the host "
            "agent spends zero tokens waiting."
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
                "max_turns": {"type": "integer", "minimum": 1, "maximum": 50, "default": 12},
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
            "Fan out multiple independent sub-tasks across distinct logged-in Gemini Web "
            "worker accounts concurrently."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "project_id": {"type": "string", "default": "default"},
                "backend_id": {"type": "string"},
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
        self.hub_url = (hub_url or os.environ.get("GEMBRIDGE_HUB_URL") or "http://127.0.0.1:18765").rstrip("/")
        self.hub_key = hub_key if hub_key is not None else os.environ.get("GEMBRIDGE_HUB_KEY", "")
        self.timeout_s = timeout_s
        self._transport = transport

    def _endpoint(self) -> str:
        if self.hub_key:
            return f"/mcp/hub/{self.hub_key}"
        return "/mcp/hub"

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.hub_url,
            timeout=self.timeout_s,
            trust_env=False,
            transport=self._transport,
        )

    async def _call_hub_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
        headers = {"Authorization": f"Bearer {self.hub_key}"} if self.hub_key else {}
        async with self._client() as client:
            resp = await client.post(self._endpoint(), json=payload, headers=headers)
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

    async def handle_tool_call(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = dict(arguments or {})
        if name == "delegate_to_gemini":
            return await self._call_hub_tool("dispatch_autonomous_mission", args)
        if name == "delegate_parallel_workers":
            project_id = str(args.get("project_id") or "default")
            backend_id = args.get("backend_id")
            results = []
            for item in args.get("tasks") or []:
                sub_args = dict(item)
                sub_args.setdefault("project_id", project_id)
                if backend_id and "backend_id" not in sub_args:
                    sub_args["backend_id"] = backend_id
                results.append(await self._call_hub_tool("dispatch_autonomous_mission", sub_args))
            return {"project_id": project_id, "dispatched": results, "count": len(results)}
        if name == "check_worker_status":
            return await self._call_hub_tool("get_task_status", {"task_id": str(args["task_id"])})
        if name == "list_worker_accounts":
            async with self._client() as client:
                hr = await client.get("/health")
                hr.raise_for_status()
                health = hr.json()
                acct_resp = await client.get("/api/accounts")
                accounts = acct_resp.json() if acct_resp.status_code == 200 else []
            return {"health": health, "accounts": accounts}
        if name == "rollback_worker_changes":
            return await self._call_hub_tool("rollback_changeset", args)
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
