"""Loopback-only guard keeping the local admin console off the public tunnel."""

from __future__ import annotations

import ipaddress
import json
from collections.abc import Iterable
from typing import Any
from urllib.parse import urlparse

# Paths intentionally reachable through the public HTTPS tunnel (each is separately authenticated
# or carries no secrets). Everything else is treated as local-console-only (default deny).
PUBLIC_EXACT_PATHS = frozenset(
    {"/health", "/register", "/authorize", "/token", "/api/peer/rpc", "/mcp"}
)
PUBLIC_PREFIXES = ("/mcp/", "/.well-known/")

# Headers injected by Cloudflare / ngrok / reverse proxies. Their presence means the request did
# not originate directly on this machine's loopback interface.
FORWARDING_HEADERS = frozenset(
    {
        "cf-connecting-ip",
        "cf-ray",
        "cf-visitor",
        "true-client-ip",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "x-real-ip",
        "forwarded",
    }
)
LOOPBACK_HOSTNAMES = frozenset({"127.0.0.1", "localhost", "::1"})


def is_public_path(path: str) -> bool:
    """Return True for routes that may be served over the public tunnel."""
    return path in PUBLIC_EXACT_PATHS or path.startswith(PUBLIC_PREFIXES)


def _normalize_host(value: str) -> str:
    host = value.strip().lower()
    if host.startswith("["):
        end = host.find("]")
        return host[1:end] if end > 0 else host
    if host.count(":") == 1:
        return host.split(":", 1)[0]
    return host


def client_is_loopback(client: Any) -> bool:
    """Check the ASGI `client` tuple (host, port) against loopback addresses."""
    if not client:
        return False
    raw = str(client[0])
    try:
        ip = ipaddress.ip_address(raw)
    except ValueError:
        return raw.lower() == "localhost"
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    return ip.is_loopback


def is_loopback_request(headers: Iterable[tuple[Any, Any]], client: Any) -> bool:
    """True only for direct local requests: no proxy headers, loopback Host, loopback peer."""
    normalized: dict[str, str] = {}
    for name, value in headers:
        key = name.decode("latin-1") if isinstance(name, bytes) else str(name)
        val = value.decode("latin-1") if isinstance(value, bytes) else str(value)
        normalized[key.lower()] = val
    if any(h in normalized for h in FORWARDING_HEADERS):
        return False
    host = normalized.get("host")
    if host is not None and _normalize_host(host) not in LOOPBACK_HOSTNAMES:
        return False
    return client_is_loopback(client)


def request_is_loopback(request: Any) -> bool:
    """Starlette Request helper."""
    return is_loopback_request(request.scope.get("headers", []), request.scope.get("client"))


def _origin_allowed(scope: dict[str, Any]) -> bool:
    """Block cross-site browser requests (CSRF) to state-changing console routes."""
    origin = None
    for name, value in scope.get("headers", []):
        key = name.decode("latin-1") if isinstance(name, bytes) else str(name)
        if key.lower() == "origin":
            origin = value.decode("latin-1") if isinstance(value, bytes) else str(value)
            break
    if origin is None:
        return True
    if scope.get("type") == "http" and str(scope.get("method", "GET")).upper() in (
        "GET",
        "HEAD",
        "OPTIONS",
    ):
        return True
    hostname = (urlparse(origin).hostname or "").lower()
    return hostname in LOOPBACK_HOSTNAMES


class LoopbackGuardMiddleware:
    """Pure-ASGI middleware returning 403 for console routes reached via public tunnels."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        path = str(scope.get("path", ""))
        if is_public_path(path) or (
            is_loopback_request(scope.get("headers", []), scope.get("client"))
            and _origin_allowed(scope)
        ):
            await self.app(scope, receive, send)
            return
        if scope_type == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return
        body = json.dumps(
            {"detail": "Forbidden: the GemBridge console is only available on the local machine."}
        ).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 403,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"cache-control", b"no-store"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})
