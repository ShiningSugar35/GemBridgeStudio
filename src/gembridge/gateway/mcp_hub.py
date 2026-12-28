"""Single-port multiplexed Streamable HTTP MCP Hub + FlightRecorder (with 128 KB reverse tail)."""

from __future__ import annotations

import hashlib
import json
import threading
import uuid
from dataclasses import asdict
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from gembridge import __version__
from gembridge.backends.base import ExecutionBackend
from gembridge.core.models import IN_FLIGHT_TASK_STATUSES, utc_now_iso
from gembridge.core.security import SecurityError, redact_secrets
from gembridge.gateway.auth import (
    DEFAULT_OAUTH_STORE_FILENAME,
    CapabilityAuth,
    create_oauth_router,
    issuer_from_request,
)
from gembridge.gateway.catalog import ToolScope, list_tools_for_scope
from gembridge.gateway.guard import request_is_loopback
from gembridge.gateway.tools import (
    ChangesetConflictError,
    TaskRuntimeStore,
    ToolDispatcher,
)

DEFAULT_PROTOCOL_VERSION = "2025-11-25"
MODERN_PROTOCOL_VERSION = "2026-07-28"
SUPPORTED_PROTOCOL_VERSIONS = (MODERN_PROTOCOL_VERSION, DEFAULT_PROTOCOL_VERSION)
STRUCTURED_CONTENT_MAX_BYTES = 4096
DEFAULT_FLIGHT_MAX_BYTES = 4 * 1024 * 1024  # 4 MB rotating JSONL
FLIGHT_TAIL_READ_MAX_BYTES = 128 * 1024  # 128 KB bounded tail window
MAX_WAIT_TIMEOUT_S = 600.0


class FlightRecorder:
    """Thread-safe 4 MB rotating masked JSONL flight log with bounded 128 KB tail reader."""

    def __init__(
        self,
        log_path: Path,
        *,
        max_bytes: int = DEFAULT_FLIGHT_MAX_BYTES,
        backup_count: int = 3,
    ) -> None:
        self.log_path = log_path
        self.max_bytes = max(1024, int(max_bytes))
        self.backup_count = max(1, int(backup_count))
        self._lock = threading.Lock()
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def _rotate_if_needed(self, incoming_bytes: int) -> None:
        if not self.log_path.is_file():
            return
        if self.log_path.stat().st_size + incoming_bytes <= self.max_bytes:
            return
        for idx in range(self.backup_count - 1, 0, -1):
            src = self.log_path.with_name(f"{self.log_path.name}.{idx}")
            dst = self.log_path.with_name(f"{self.log_path.name}.{idx + 1}")
            if src.is_file():
                src.replace(dst)
        self.log_path.replace(self.log_path.with_name(f"{self.log_path.name}.1"))

    def record(self, event: str, payload: dict[str, Any]) -> None:
        safe_raw = redact_secrets(json.dumps(payload, ensure_ascii=True, separators=(",", ":")))
        entry = {
            "ts": utc_now_iso(),
            "event": event,
            "data": json.loads(safe_raw) if safe_raw.startswith("{") else safe_raw,
        }
        line = json.dumps(entry, ensure_ascii=True, separators=(",", ":")) + "\n"
        encoded = line.encode("utf-8")
        with self._lock:
            self._rotate_if_needed(len(encoded))
            with self.log_path.open("ab") as fh:
                fh.write(encoded)

    @staticmethod
    def _read_file_tail_lines(path: Path, max_bytes: int) -> tuple[list[bytes], int]:
        if not path.is_file() or max_bytes <= 0:
            return [], 0
        size = path.stat().st_size
        if size <= 0:
            return [], 0
        offset = max(0, size - max_bytes)
        with path.open("rb") as fh:
            fh.seek(offset)
            chunk = fh.read(max_bytes)
        if offset > 0:
            nl = chunk.find(b"\n")
            chunk = chunk[nl + 1 :] if nl >= 0 else b""
        lines = [ln for ln in chunk.splitlines() if ln.strip()]
        return lines, min(size, max_bytes)

    def tail(self, limit: int = 150) -> list[dict[str, Any]]:
        """Read up to `limit` newest JSONL entries using at most 128 KB of tail I/O."""
        cap = max(1, min(500, int(limit)))
        budget = FLIGHT_TAIL_READ_MAX_BYTES
        raw_lines: list[bytes] = []
        with self._lock:
            primary_lines, used = self._read_file_tail_lines(self.log_path, budget)
            budget = max(0, budget - used)
            if len(primary_lines) < cap and budget > 0:
                bak1 = self.log_path.with_name(f"{self.log_path.name}.1")
                older_lines, _ = self._read_file_tail_lines(bak1, budget)
                raw_lines.extend(older_lines)
            raw_lines.extend(primary_lines)

        out: list[dict[str, Any]] = []
        for raw in reversed(raw_lines):
            if len(out) >= cap:
                break
            try:
                parsed = json.loads(raw.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                out.append(parsed)
        return out


def _rpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": code, "message": redact_secrets(message)},
    }


def _rpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _summarize_tool_args_for_log(args: Any) -> dict[str, Any]:
    """Keep flight log entries compact without bloating flight.jsonl with full file writes."""
    if not isinstance(args, dict):
        return {}
    compact: dict[str, Any] = {}
    for k, v in args.items():
        if k in ("content", "patch") and isinstance(v, str) and len(v) > 160:
            compact[k] = f"<{len(v)} chars>"
        elif k == "operations" and isinstance(v, list):
            compact[k] = [
                {"op": item.get("op"), "path": item.get("path")}
                for item in v[:12]
                if isinstance(item, dict)
            ]
        elif k == "ops" and isinstance(v, list):
            compact[k] = [
                {"op": item.get("op"), "path": item.get("path") or item.get("query")}
                for item in v[:12]
                if isinstance(item, dict)
            ]
        elif isinstance(v, str) and len(v) > 240:
            compact[k] = v[:240] + "..."
        else:
            compact[k] = v
    return compact


class GemBridgeHub:
    """In-process state holder backing the FastAPI multiplexed MCP Hub."""

    def __init__(
        self,
        backends: dict[str, ExecutionBackend],
        *,
        default_backend_id: str = "local",
        auth: CapabilityAuth | None = None,
        task_store: TaskRuntimeStore | None = None,
        state_dir: Path | None = None,
        flight_log_path: Path | None = None,
        cas_max_bytes: int = 50 * 1024 * 1024,
        output_max_bytes: int = 6144,
        server_name: str = "GemBridge",
    ) -> None:
        self.backends = backends
        self.default_backend_id = default_backend_id
        self.auth = auth or CapabilityAuth(
            store_path=(state_dir / DEFAULT_OAUTH_STORE_FILENAME)
            if state_dir is not None
            else None
        )
        self.task_store = task_store or TaskRuntimeStore(state_dir=state_dir)
        self.dispatcher = ToolDispatcher(
            backends,
            default_backend_id=default_backend_id,
            task_store=self.task_store,
            cas_max_bytes=cas_max_bytes,
            output_max_bytes=output_max_bytes,
        )
        self.server_name = server_name
        self.flight = (
            FlightRecorder(flight_log_path)
            if flight_log_path is not None
            else (
                FlightRecorder(state_dir / "logs" / "flight.jsonl")
                if state_dir is not None
                else None
            )
        )
        self.task_store.add_state_listener(self.record_event)
        if self.auth.event_listener is None:
            self.auth.set_event_listener(self.record_event)

    def record_event(self, event: str, payload: dict[str, Any]) -> None:
        if self.flight is not None:
            self.flight.record(event, payload)

    @property
    def instance_id(self) -> str:
        """Short non-reversible fingerprint so tunnels can confirm they reach THIS instance."""
        digest = hashlib.sha256(b"gembridge-instance:" + self.auth.hub_key.encode("utf-8"))
        return digest.hexdigest()[:12]

    async def handle_jsonrpc_message(
        self,
        msg: dict[str, Any],
        *,
        scope: ToolScope,
        worker_slot: str | None = None,
        profile: str | None = None,
        protocol_header: str | None = None,
        mcp_session_id: str | None = None,
        is_public_alias: bool = False,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Dispatch a single MCP JSON-RPC 2.0 request. Returns (response_or_none, session_id)."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return _rpc_error(None, -32600, "Invalid JSON-RPC 2.0 request."), None

        method = msg.get("method")
        req_id = msg.get("id")
        params = msg.get("params") or {}
        if not isinstance(params, dict):
            return _rpc_error(req_id, -32602, "params must be an object."), None

        if "id" not in msg or method == "notifications/initialized":
            return None, None

        meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
        meta_version = meta.get("io.modelcontextprotocol/protocolVersion")
        modern = method != "initialize" and (
            method == "server/discover"
            or bool(meta_version or meta.get("clientInfo") or meta.get("clientCapabilities"))
        )
        if modern:
            requested = str(meta_version or protocol_header or "")
            if requested and requested not in SUPPORTED_PROTOCOL_VERSIONS:
                return (
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32022,
                            "message": "Unsupported protocol version",
                            "data": {
                                "supported": list(SUPPORTED_PROTOCOL_VERSIONS),
                                "requested": requested,
                            },
                        },
                    },
                    None,
                )
        if method == "server/discover":
            return (
                _rpc_result(
                    req_id,
                    {
                        "supportedVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                        "capabilities": {"tools": {"listChanged": False}},
                        "instructions": "GemBridge Studio MCP gateway (stateless 2026-07-28 mode).",
                        "_meta": {
                            "io.modelcontextprotocol/serverInfo": {
                                "name": self.server_name,
                                "version": __version__,
                            }
                        },
                        "ttlMs": 0,
                        "cacheScope": "private",
                        "resultType": "complete",
                    },
                ),
                None,
            )

        if method == "initialize":
            session_id = uuid.uuid4().hex
            proto = str(params.get("protocolVersion") or DEFAULT_PROTOCOL_VERSION)
            return (
                _rpc_result(
                    req_id,
                    {
                        "protocolVersion": proto,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {"name": self.server_name, "version": __version__},
                    },
                ),
                session_id,
            )

        if method == "ping":
            return _rpc_result(req_id, {}), None

        if method == "tools/list":
            tools = list_tools_for_scope(
                scope, profile=profile, is_public_alias=is_public_alias
            )
            return _rpc_result(req_id, {"tools": tools}), None

        if method == "tools/call":
            tool_name = str(params.get("name") or "")
            tool_args = params.get("arguments") or {}
            if self.flight is not None:
                self.flight.record(
                    "tools/call",
                    {
                        "scope": scope,
                        "worker_slot": worker_slot,
                        "mcp_session_id": (mcp_session_id or "")[:12] or None,
                        "tool": tool_name,
                        "arguments": _summarize_tool_args_for_log(tool_args),
                    },
                )
            visible_names = {
                t["name"]
                for t in list_tools_for_scope(
                    scope, profile=profile, is_public_alias=is_public_alias
                )
            }
            if tool_name not in visible_names:
                return (
                    _rpc_error(
                        req_id,
                        -32601,
                        f"Tool {tool_name!r} is not available on scope={scope} profile={profile or 'default'}. "
                        f"Available: {', '.join(sorted(visible_names))}",
                    ),
                    None,
                )
            try:
                output = await self.dispatcher.call_tool(
                    tool_name,
                    tool_args,
                    worker_slot=worker_slot,
                    mcp_session_id=mcp_session_id,
                )
                content: list[dict[str, Any]] = []
                if isinstance(output, dict) and output.get("kind") == "image" and output.get("image_base64"):
                    payload = dict(output)
                    image_b64 = str(payload.pop("image_base64"))
                    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                    content = [
                        {"type": "text", "text": text},
                        {
                            "type": "image",
                            "data": image_b64,
                            "mimeType": str(payload.get("mime_type") or "image/png"),
                        },
                    ]
                    structured: dict[str, Any] | None = payload
                else:
                    text = json.dumps(output, ensure_ascii=False, separators=(",", ":"))
                    content = [{"type": "text", "text": text}]
                    structured = (
                        output
                        if len(text.encode("utf-8")) <= STRUCTURED_CONTENT_MAX_BYTES
                        else None
                    )
                result: dict[str, Any] = {"content": content, "isError": False}
                if structured is not None:
                    result["structuredContent"] = structured
                return _rpc_result(req_id, result), None
            except (ChangesetConflictError, SecurityError) as exc:
                if self.flight is not None:
                    self.flight.record(
                        "tools/error",
                        {"tool": tool_name, "error": redact_secrets(str(exc))[:240]},
                    )
                return (
                    _rpc_result(
                        req_id,
                        {
                            "content": [{"type": "text", "text": redact_secrets(str(exc))}],
                            "isError": True,
                        },
                    ),
                    None,
                )
            except Exception as exc:  # noqa: BLE001 - surface tool failures as MCP isError
                if self.flight is not None:
                    self.flight.record(
                        "tools/error",
                        {"tool": tool_name, "error": redact_secrets(str(exc))[:240]},
                    )
                return (
                    _rpc_result(
                        req_id,
                        {
                            "content": [{"type": "text", "text": redact_secrets(str(exc))}],
                            "isError": True,
                        },
                    ),
                    None,
                )

        return _rpc_error(req_id, -32601, f"Method not found: {method}"), None


def create_app(hub: GemBridgeHub) -> FastAPI:
    """Create the single-port FastAPI Streamable HTTP MCP gateway app."""
    app = FastAPI(title="GemBridge Studio Gateway", version=__version__)
    app.state.hub = hub
    app.state.shutting_down = False
    app.state.shutdown_event = None
    app.include_router(create_oauth_router(hub.auth))

    def _unauthorized(
        request: Request,
        resource_path: str,
        *,
        has_path_key: bool = False,
    ) -> HTTPException:
        """401 carrying the RFC 9728 discovery header so OAuth clients can start DCR."""
        auth_header = request.headers.get("authorization")
        reason = hub.auth.diagnose_auth_failure(
            resource_path=resource_path,
            query_token=request.query_params.get("token"),
            authorization=auth_header,
            has_path_key=has_path_key,
        )
        hub.record_event(
            "auth/401",
            {
                "resource": resource_path,
                "method": request.method,
                "reason": reason,
                "has_bearer": bool(
                    auth_header and auth_header.strip().lower().startswith("bearer ")
                ),
                "user_agent": (request.headers.get("user-agent") or "")[:80],
            },
        )
        meta = (
            f"{issuer_from_request(request)}/.well-known/oauth-protected-resource{resource_path}"
        )
        return HTTPException(
            status_code=401,
            detail="Invalid or missing capability key / access token.",
            headers={"WWW-Authenticate": f'Bearer resource_metadata="{meta}"'},
        )

    @app.get("/health")
    async def health(request: Request) -> JSONResponse:
        cors = {"Access-Control-Allow-Origin": "*"}
        if getattr(app.state, "shutting_down", False):
            return JSONResponse(
                {
                    "status": "shutting_down",
                    "service": "gembridge",
                    "version": __version__,
                    "instance_id": hub.instance_id,
                },
                status_code=503,
                headers=cors,
            )
        public: dict[str, Any] = {
            "status": "ok",
            "service": "gembridge",
            "version": __version__,
            "instance_id": hub.instance_id,
        }
        if not request_is_loopback(request):
            return JSONResponse(public, headers=cors)
        active_mission_states = ("queued", *IN_FLIGHT_TASK_STATUSES)
        return JSONResponse(
            {
                **public,
                "workspaces": list(hub.backends.keys()),
                "pending_tasks": hub.task_store.pending_count(),
                "active_missions": sum(
                    1
                    for m in hub.task_store.list_missions()
                    if m.status in active_mission_states
                ),
            },
            headers=cors,
        )

    async def _dispatch_mcp(
        request: Request,
        *,
        scope: ToolScope,
        worker_slot: str | None = None,
        profile: str | None = None,
        is_public_alias: bool = False,
    ) -> Response:
        raw_body = await request.body()
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return JSONResponse(_rpc_error(None, -32700, "Parse error."), status_code=400)

        protocol_header = request.headers.get("mcp-protocol-version")
        active_sid = request.headers.get("mcp-session-id") or None
        headers: dict[str, str] = {}
        if isinstance(payload, list):
            responses = []
            for item in payload:
                resp, sid = await hub.handle_jsonrpc_message(
                    item,
                    scope=scope,
                    worker_slot=worker_slot,
                    profile=profile,
                    protocol_header=protocol_header,
                    mcp_session_id=active_sid,
                    is_public_alias=is_public_alias,
                )
                if sid:
                    active_sid = sid
                    headers["Mcp-Session-Id"] = sid
                if resp is not None:
                    responses.append(resp)
            if not responses:
                return Response(status_code=202, headers=headers)
            return JSONResponse(responses, headers=headers)

        resp, sid = await hub.handle_jsonrpc_message(
            payload,
            scope=scope,
            worker_slot=worker_slot,
            profile=profile,
            protocol_header=protocol_header,
            mcp_session_id=active_sid,
            is_public_alias=is_public_alias,
        )
        if sid:
            headers["Mcp-Session-Id"] = sid
        if resp is None:
            return Response(status_code=202, headers=headers)
        return JSONResponse(resp, headers=headers)

    @app.post("/mcp/hub/{path_key}")
    @app.post("/mcp/hub")
    async def mcp_hub_post(request: Request, path_key: str | None = None) -> Response:
        ok = hub.auth.validate_hub(
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp/hub", has_path_key=bool(path_key))
        return await _dispatch_mcp(request, scope="hub", profile=request.query_params.get("profile"))

    @app.delete("/mcp/hub/{path_key}")
    @app.delete("/mcp/hub")
    async def mcp_hub_delete(request: Request, path_key: str | None = None) -> Response:
        ok = hub.auth.validate_hub(
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp/hub", has_path_key=bool(path_key))
        return Response(status_code=204)

    @app.post("/mcp/worker-{slot}/{path_key}")
    @app.post("/mcp/worker-{slot}")
    async def mcp_worker_post(
        request: Request,
        slot: str,
        path_key: str | None = None,
    ) -> Response:
        ok = hub.auth.validate_worker(
            slot,
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, f"/mcp/worker-{slot}", has_path_key=bool(path_key))
        return await _dispatch_mcp(
            request, scope="worker", worker_slot=slot, profile=request.query_params.get("profile")
        )

    @app.delete("/mcp/worker-{slot}/{path_key}")
    @app.delete("/mcp/worker-{slot}")
    async def mcp_worker_delete(
        request: Request,
        slot: str,
        path_key: str | None = None,
    ) -> Response:
        ok = hub.auth.validate_worker(
            slot,
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, f"/mcp/worker-{slot}", has_path_key=bool(path_key))
        return Response(status_code=204)

    @app.post("/mcp/{path_key}")
    @app.post("/mcp")
    async def mcp_root_post(request: Request, path_key: str | None = None) -> Response:
        ok = hub.auth.validate_hub(
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp", has_path_key=bool(path_key))
        return await _dispatch_mcp(
            request,
            scope="hub",
            profile=request.query_params.get("profile"),
            is_public_alias=True,
        )

    @app.delete("/mcp/{path_key}")
    @app.delete("/mcp")
    async def mcp_root_delete(request: Request, path_key: str | None = None) -> Response:
        ok = hub.auth.validate_hub(
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp", has_path_key=bool(path_key))
        return Response(status_code=204)

    @app.get("/mcp/{path_key}")
    @app.get("/mcp")
    async def mcp_root_get(request: Request, path_key: str | None = None) -> Response:
        ok = hub.auth.validate_hub(
            path_key,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp", has_path_key=bool(path_key))
        return Response(status_code=405, headers={"Allow": "POST, DELETE"})

    @app.post("/api/tasks/wait")
    async def api_wait_for_tasks(request: Request) -> JSONResponse:
        """Event-driven long-wait endpoint (hub-auth only, up to 600s) for local stdio bridge."""
        ok = hub.auth.validate_hub(
            None,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp")
        try:
            body = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Invalid JSON body.") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="Body must be a JSON object.")
        raw_ids = body.get("task_ids")
        if not isinstance(raw_ids, list) or not raw_ids:
            raise HTTPException(status_code=400, detail="task_ids must be a non-empty list.")
        task_ids = [str(x) for x in raw_ids if str(x).strip()]
        if not task_ids:
            raise HTTPException(status_code=400, detail="task_ids must contain non-empty ids.")
        try:
            timeout_s = float(body.get("timeout_s", 120.0))
        except (TypeError, ValueError):
            timeout_s = 120.0
        timeout_s = min(MAX_WAIT_TIMEOUT_S, max(0.0, timeout_s))
        result = await hub.task_store.wait_for_tasks(task_ids, timeout_s=timeout_s)
        return JSONResponse(result)

    @app.post("/api/tasks/{task_id}/cancel")
    async def api_cancel_task(task_id: str, request: Request) -> JSONResponse:
        """Host stop-loss endpoint: cancel a stuck worker task and linked missions."""
        ok = hub.auth.validate_hub(
            None,
            query_token=request.query_params.get("token"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise _unauthorized(request, "/mcp")
        body: dict[str, Any] = {}
        raw = await request.body()
        if raw:
            try:
                parsed = json.loads(raw.decode("utf-8"))
                if isinstance(parsed, dict):
                    body = parsed
            except (UnicodeDecodeError, json.JSONDecodeError):
                body = {}
        result = hub.task_store.cancel_task(
            task_id, reason=str(body.get("reason") or "")
        )
        if not result.get("found"):
            raise HTTPException(status_code=404, detail=f"Task not found: {task_id}")
        return JSONResponse(result)

    @app.post("/api/peer/rpc")
    async def peer_rpc(request: Request) -> JSONResponse:
        ok = hub.auth.validate_peer(
            request.headers.get("x-gembridge-pairing-code"),
            authorization=request.headers.get("authorization"),
        )
        if not ok:
            raise HTTPException(status_code=401, detail="Invalid peer pairing code or token.")
        body = await request.json()
        method = str(body.get("method") or "")
        params = dict(body.get("params") or {})
        be = hub.backends.get(hub.default_backend_id) or next(iter(hub.backends.values()))
        if method == "read_file":
            return JSONResponse(asdict(await be.read_file(**params)))
        if method == "write_file":
            return JSONResponse(asdict(await be.write_file(**params)))
        if method == "apply_patch":
            return JSONResponse(asdict(await be.apply_patch(**params)))
        if method == "delete_file":
            return JSONResponse(asdict(await be.delete_file(**params)))
        if method == "list_tree":
            entries = await be.list_tree(**params)
            return JSONResponse({"entries": [asdict(e) for e in entries]})
        if method == "search_text":
            return JSONResponse(asdict(await be.search_text(**params)))
        if method == "exec_command":
            return JSONResponse(asdict(await be.exec_command(**params)))
        if method == "start_bg_task":
            return JSONResponse(asdict(await be.start_bg_task(**params)))
        if method == "poll_bg_task":
            return JSONResponse(asdict(await be.poll_bg_task(**params)))
        if method == "cancel_bg_task":
            return JSONResponse(asdict(await be.cancel_bg_task(**params)))
        raise HTTPException(status_code=400, detail=f"Unsupported peer RPC method: {method}")

    return app
