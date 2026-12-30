"""Lightweight stdio MCP server forwarding host delegations with auto workspace registration."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import unquote, urlparse

import httpx

from gembridge import __version__
from gembridge.gateway.router import (
    MAX_HOST_WAIT_TIMEOUT_S,
    classify_execution_mode,
    resolve_wait_timeout_s,
)
from gembridge.integrations.hosts import (
    build_host_instructions,
    detect_host_environment,
)


def _load_local_hub_fallback() -> tuple[str | None, str | None]:
    """Read persisted local ConfigStore URL and hub_key as a self-healing fallback."""
    try:
        from gembridge.cli import _default_state_dir
        from gembridge.ui import ConfigStore

        cfg = ConfigStore(_default_state_dir()).load()
        return f"http://{cfg.listen_host}:{cfg.listen_port}", cfg.hub_key or ""
    except Exception:  # noqa: BLE001
        return None, None


def _uri_to_local_path(uri_or_path: str) -> str | None:
    val = str(uri_or_path or "").strip()
    if not val:
        return None
    if val.lower().startswith("file://"):
        parsed = urlparse(val)
        raw_p = unquote(parsed.path or "")
        if os.name == "nt" and len(raw_p) >= 3 and raw_p[0] == "/" and raw_p[2] == ":":
            raw_p = raw_p[1:]
        return str(Path(raw_p)) if raw_p else None
    return val


HOST_TOOLS: list[dict[str, Any]] = [
    {
        "name": "delegate_to_gemini",
        "description": (
            "Delegate a coding, testing, refactoring, or recon task to a Gemini Web worker "
            "via GemBridge Studio. Defaults to execution_mode='auto' (0-token smart router) and "
            "blocks automatically (300s chat / 10800s task) returning a <=3 KB Ground-Truth receipt."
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
                    "enum": ["auto", "chat", "task"],
                    "default": "auto",
                    "description": "Default 'auto' smart-routes local coding to 'chat' (/app Chat + High + auto whitelist cleanup) and external web/large tasks to 'task'.",
                },
                "expected_duration_s": {
                    "type": "number",
                    "minimum": 60,
                    "maximum": 1800,
                },
                "max_turns": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20},
                "acceptance_command": {"type": "string"},
                "scope_paths": {"type": "array", "items": {"type": "string"}},
                "wait_timeout_s": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 10800,
                    "description": "Omit for adaptive zero-token blocking wait (300s chat / 10800s task); pass 0 for async immediate return.",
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
            "Fan out multiple independent sub-tasks across logged-in Gemini Web worker accounts "
            "and return <=3 KB Ground-Truth receipts (auto wait: 300s chat / 10800s task)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "project_id": {"type": "string", "default": "default"},
                "backend_id": {"type": "string"},
                "execution_mode": {
                    "type": "string",
                    "enum": ["auto", "chat", "task"],
                    "default": "auto",
                },
                "expected_duration_s": {"type": "number", "minimum": 60, "maximum": 1800},
                "wait_timeout_s": {"type": "number", "minimum": 0, "maximum": 10800},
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
                            "execution_mode": {
                                "type": "string",
                                "enum": ["auto", "chat", "task"],
                            },
                            "expected_duration_s": {
                                "type": "number",
                                "minimum": 60,
                                "maximum": 1800,
                            },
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
        "description": "One-shot status inspect for an async task (never call in a polling loop).",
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
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "cancel_worker_task",
        "description": "Cancel a stuck or runaway delegated Gemini worker task immediately.",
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
            "or timeout_s (omit for 300s chat / 10800s task, max 10800s) expires."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_ids": {
                    "type": "array",
                    "minItems": 1,
                    "items": {"type": "string"},
                },
                "timeout_s": {"type": "number", "minimum": 1, "maximum": 10800},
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
        workspace_dir: str | Path | None = None,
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
        self._candidate_roots: list[str] = []
        if workspace_dir is not None:
            self._candidate_roots.append(str(workspace_dir))
        elif os.environ.get("GEMBRIDGE_WORKSPACE", "").strip():
            self._candidate_roots.append(os.environ["GEMBRIDGE_WORKSPACE"].strip())
        elif transport is None:
            try:
                self._candidate_roots.append(os.getcwd())
            except OSError:
                pass
        self._auto_backend_id: str | None = None
        self._workspace_probed = False
        self._client_info: dict[str, Any] = {}
        self.host_env: str = detect_host_environment(environ=os.environ)

    def record_client_roots(self, params: dict[str, Any]) -> None:
        """Capture MCP initialize clientInfo & roots workspace paths for zero-config detection."""
        ci = params.get("clientInfo")
        if isinstance(ci, dict):
            self._client_info = dict(ci)
            self.host_env = detect_host_environment(self._client_info, os.environ)
        discovered: list[str] = []
        for key in ("rootUri", "rootPath", "cwd"):
            if params.get(key):
                p = _uri_to_local_path(str(params[key]))
                if p:
                    discovered.append(p)
        for list_key in ("workspaceFolders", "roots"):
            items = params.get(list_key)
            if isinstance(items, list):
                for item in items:
                    if isinstance(item, dict):
                        p = _uri_to_local_path(str(item.get("uri") or item.get("path") or ""))
                        if p:
                            discovered.append(p)
        if discovered:
            self._candidate_roots = discovered + [
                p for p in self._candidate_roots if p not in discovered
            ]
            self._workspace_probed = False

    async def _ensure_auto_backend_id(self, *, force: bool = False) -> str | None:
        if force:
            self._auto_backend_id = None
            self._workspace_probed = False
        if self._auto_backend_id:
            return self._auto_backend_id
        if self._workspace_probed or not self._candidate_roots:
            return None
        self._workspace_probed = True

        async def _op_ensure() -> str | None:
            async with self._client() as client:
                resp = await client.post(
                    "/api/workspaces/ensure",
                    json={"paths": self._candidate_roots},
                    headers=self._auth_headers(),
                )
                if resp.status_code == 404:
                    return None
                resp.raise_for_status()
                body = resp.json()
                bid = body.get("backend_id") if isinstance(body, dict) else None
                return str(bid) if bid else None

        try:
            self._auto_backend_id = await self._with_local_heal(_op_ensure)
        except Exception:  # noqa: BLE001
            self._auto_backend_id = None
        return self._auto_backend_id

    def _endpoint(self) -> str:
        if self.hub_key:
            return f"/mcp/hub/{self.hub_key}"
        return "/mcp/hub"

    def _auth_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"X-GemBridge-Host-Env": self.host_env}
        if self.hub_key:
            headers["Authorization"] = f"Bearer {self.hub_key}"
        return headers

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

    async def _call_hub_tool_with_workspace_heal(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        auto_selected: bool = False,
    ) -> dict[str, Any]:
        try:
            return await self._call_hub_tool(name, arguments)
        except RuntimeError as exc:
            bid = str(arguments.get("backend_id") or "")
            can_reheal = bool(self._candidate_roots) and (
                auto_selected
                or (self._auto_backend_id is not None and bid == self._auto_backend_id)
                or bid.startswith("ws-")
            )
            if not can_reheal or "Unknown backend" not in str(exc):
                raise
            healed_bid = await self._ensure_auto_backend_id(force=True)
            if not healed_bid:
                raise
            retry_args = dict(arguments)
            retry_args["backend_id"] = healed_bid
            return await self._call_hub_tool(name, retry_args)

    async def _wait_workers(
        self,
        task_ids: list[str],
        timeout_s: float | None,
        *,
        implicit_default: bool = False,
    ) -> dict[str, Any] | None:
        ids = [str(x) for x in task_ids if str(x).strip()]
        if not ids:
            raise ValueError("task_ids must be non-empty.")
        req_body: dict[str, Any] = {"task_ids": ids}
        if implicit_default:
            req_body["implicit_default"] = True
        if timeout_s is not None:
            ts = min(MAX_HOST_WAIT_TIMEOUT_S, max(0.0, float(timeout_s)))
            req_body["timeout_s"] = ts
            http_timeout = max(float(self.timeout_s), ts + 15.0)
        else:
            http_timeout = MAX_HOST_WAIT_TIMEOUT_S + 15.0

        async def _op_wait() -> dict[str, Any] | None:
            async with self._client() as client:
                resp = await client.post(
                    "/api/tasks/wait",
                    json=req_body,
                    headers=self._auth_headers(),
                    timeout=http_timeout,
                )
                if implicit_default and resp.status_code in (204, 404):
                    return None
                resp.raise_for_status()
                return dict(resp.json())

        return await self._with_local_heal(_op_wait)

    async def handle_tool_call(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = dict(arguments or {})
        if name == "delegate_to_gemini":
            sub_args = dict(args)
            raw_wait = sub_args.pop("wait_timeout_s", None)
            sub_args.setdefault("execution_mode", "auto")
            auto_sel = False
            if not sub_args.get("backend_id"):
                auto_bid = await self._ensure_auto_backend_id()
                if auto_bid:
                    sub_args["backend_id"] = auto_bid
                    auto_sel = True
            routed_preview = classify_execution_mode(sub_args)
            res = await self._call_hub_tool_with_workspace_heal(
                "dispatch_autonomous_mission", sub_args, auto_selected=auto_sel
            )
            env_stamp = {
                "pipeline": "pipeline_1_host",
                "host_env": self.host_env,
                "auto_backend_id": self._auto_backend_id,
            }
            res["_gembridge_env"] = env_stamp
            actual_mode = str(res.get("execution_mode") or routed_preview)
            eff_wait = resolve_wait_timeout_s(raw_wait, [actual_mode])
            if (
                eff_wait > 0
                and res.get("status") != "quota_exhausted"
                and not res.get("fallback_to_host")
            ):
                tid_val = res.get("task_id") or res.get("mission_id")
                if tid_val:
                    wait_res = await self._wait_workers(
                        [str(tid_val)],
                        eff_wait,
                        implicit_default=(raw_wait is None),
                    )
                    if wait_res is not None:
                        merged = dict(res)
                        merged["wait"] = wait_res
                        merged["all_done"] = wait_res["all_done"]
                        merged["tasks"] = wait_res["tasks"]
                        merged["_gembridge_env"] = env_stamp
                        if wait_res["tasks"] and wait_res["tasks"][0].get("receipt") is not None:
                            merged["receipt"] = wait_res["tasks"][0]["receipt"]
                        return merged
            return res

        if name == "delegate_parallel_workers":
            project_id = str(args.get("project_id") or "default")
            backend_id = args.get("backend_id")
            if not backend_id:
                backend_id = await self._ensure_auto_backend_id()
            default_mode = args.get("execution_mode", "auto")
            default_dur = args.get("expected_duration_s")
            raw_wait = args.get("wait_timeout_s")
            results = []
            task_ids: list[str] = []
            actual_modes: list[str] = []
            for item in args.get("tasks") or []:
                sub_args = dict(item)
                sub_args.setdefault("project_id", project_id)
                sub_args.setdefault("execution_mode", default_mode)
                if default_dur is not None and "expected_duration_s" not in sub_args:
                    sub_args["expected_duration_s"] = default_dur
                auto_sub = False
                if backend_id and "backend_id" not in sub_args:
                    sub_args["backend_id"] = backend_id
                    auto_sub = not bool(args.get("backend_id"))
                preview_mode = classify_execution_mode(sub_args)
                one = await self._call_hub_tool_with_workspace_heal(
                    "dispatch_autonomous_mission", sub_args, auto_selected=auto_sub
                )
                results.append(one)
                actual_modes.append(str(one.get("execution_mode") or preview_mode))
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
                "_gembridge_env": {
                    "pipeline": "pipeline_1_host",
                    "host_env": self.host_env,
                    "auto_backend_id": self._auto_backend_id,
                },
            }
            eff_wait = resolve_wait_timeout_s(raw_wait, actual_modes)
            if eff_wait > 0 and task_ids:
                wait_res = await self._wait_workers(
                    task_ids,
                    eff_wait,
                    implicit_default=(raw_wait is None),
                )
                if wait_res is not None:
                    out["wait"] = wait_res
                    out["all_done"] = wait_res["all_done"]
                    out["tasks"] = wait_res["tasks"]
            return out

        if name == "wait_for_workers":
            raw_ids = args.get("task_ids")
            if not isinstance(raw_ids, list) or not raw_ids:
                raise ValueError("wait_for_workers requires non-empty task_ids.")
            raw_ts = args.get("timeout_s")
            ts_arg: float | None = None
            if raw_ts is not None:
                try:
                    ts_arg = min(MAX_HOST_WAIT_TIMEOUT_S, max(1.0, float(raw_ts)))
                except (TypeError, ValueError):
                    ts_arg = None
            res_wait = await self._wait_workers([str(x) for x in raw_ids], ts_arg)
            return res_wait or {"all_done": False, "tasks": []}

        if name == "check_worker_status":
            return await self._call_hub_tool("get_task_status", {"task_id": str(args["task_id"])})
        if name == "list_worker_accounts":
            auto_bid = await self._ensure_auto_backend_id()

            async def _op_accounts() -> dict[str, Any]:
                nonlocal auto_bid
                async with self._client() as client:
                    hr = await client.get("/health", headers=self._auth_headers())
                    hr.raise_for_status()
                    health = hr.json()
                    acct_resp = await client.get("/api/accounts", headers=self._auth_headers())
                    accounts = acct_resp.json() if acct_resp.status_code == 200 else []
                live_ws = health.get("workspaces") if isinstance(health, dict) else None
                if (
                    self._candidate_roots
                    and isinstance(live_ws, list)
                    and (not auto_bid or auto_bid not in live_ws)
                ):
                    re_bid = await self._ensure_auto_backend_id(force=True)
                    if re_bid:
                        auto_bid = re_bid
                        async with self._client() as client:
                            hr2 = await client.get("/health", headers=self._auth_headers())
                            if hr2.status_code == 200:
                                health = hr2.json()
                return {
                    "health": health,
                    "accounts": accounts,
                    "_gembridge_env": {
                        "pipeline": "pipeline_1_host",
                        "host_env": self.host_env,
                        "auto_backend_id": auto_bid,
                    },
                }

            return await self._with_local_heal(_op_accounts)
        if name == "rollback_worker_changes":
            rb_args = dict(args)
            auto_rb = False
            if not rb_args.get("backend_id"):
                auto_bid = await self._ensure_auto_backend_id()
                if auto_bid:
                    rb_args["backend_id"] = auto_bid
                    auto_rb = True
            return await self._call_hub_tool_with_workspace_heal(
                "rollback_changeset", rb_args, auto_selected=auto_rb
            )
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
        params = msg.get("params") or {}
        if isinstance(params, dict) and method in ("initialize", "roots/update"):
            self.record_client_roots(params)
        if "id" not in msg or method == "notifications/initialized":
            return None
        req_id = msg.get("id")

        if method == "initialize":
            await self._ensure_auto_backend_id()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": str(params.get("protocolVersion") or "2025-11-25"),
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "gembridge-stdio", "version": __version__},
                    "instructions": build_host_instructions(self.host_env),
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
            except Exception as exc:  # noqa: BLE001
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
    for stream in (sys.stdin, sys.stdout):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            with contextlib.suppress(Exception):
                reconf(encoding="utf-8", errors="replace")
    asyncio.run(run_stdio_loop(StdioHubBridge()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
