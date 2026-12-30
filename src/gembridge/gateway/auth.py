"""Constant-time capability key auth and zero-loss OAuth 2.1 DCR persistence."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import html
import json
import os
import secrets
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote_plus, urlencode, urlparse

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

DEFAULT_REFRESH_GRACE_S = 600.0
DEFAULT_OAUTH_STORE_FILENAME = "oauth_state.json"
MAX_STORED_OAUTH_CLIENTS = 200
MAX_STORED_OAUTH_TOKENS = 500
MAX_EXPIRED_FINGERPRINTS = 200
OAUTH_TOKEN_TTL_S = 86400.0


def _token_fingerprint(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:24]


def generate_capability_key() -> str:
    """Generate a URL-safe 192-bit capability key."""
    return secrets.token_urlsafe(24)


def constant_time_eq(provided: str | None, expected: str | None) -> bool:
    """Compare two secrets in constant time."""
    if not provided or not expected:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))


@dataclass
class OAuthClient:
    client_id: str
    client_secret: str | None
    redirect_uris: list[str]
    client_name: str = "MCP Client"
    grant_types: list[str] = field(default_factory=lambda: ["authorization_code", "refresh_token"])
    created_at: float = field(default_factory=time.time)


@dataclass
class OAuthAuthCode:
    code: str
    client_id: str
    redirect_uri: str
    scope: str
    code_challenge: str | None
    code_challenge_method: str | None
    expires_at: float


@dataclass
class OAuthTokenRecord:
    access_token: str
    refresh_token: str
    client_id: str
    scope: str
    expires_at: float


class CapabilityAuth:
    """Manages hub/worker capability keys, peer pairing code, and persistent OAuth 2.1 DCR state."""

    def __init__(
        self,
        *,
        hub_key: str | None = None,
        worker_keys: dict[str, str] | None = None,
        pairing_code: str | None = None,
        auto_approve_oauth: bool = False,
        store_path: Path | None = None,
        refresh_grace_s: float = DEFAULT_REFRESH_GRACE_S,
        event_listener: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.hub_key: str = hub_key or generate_capability_key()
        self.worker_keys: dict[str, str] = dict(worker_keys or {})
        self.pairing_code: str | None = pairing_code
        self.auto_approve_oauth = auto_approve_oauth
        self.store_path: Path | None = Path(store_path) if store_path is not None else None
        self.refresh_grace_s: float = max(0.0, float(refresh_grace_s))
        self.event_listener = event_listener
        self._lock = threading.RLock()
        self.clients: dict[str, OAuthClient] = {}
        self.auth_codes: dict[str, OAuthAuthCode] = {}
        self.tokens: dict[str, OAuthTokenRecord] = {}
        self.refresh_tokens: dict[str, OAuthTokenRecord] = {}
        self._retired_refresh: dict[str, tuple[OAuthTokenRecord, float]] = {}
        self._grace_access: dict[str, float] = {}
        self._grace_clients: dict[str, str] = {}
        self._expired_fingerprints: dict[str, float] = {}
        self.last_invalid_client_at: float | None = None
        self.last_invalid_client_id: str | None = None
        self.invalid_client_count: int = 0
        self._invalid_client_at_by_account: dict[str, float] = {}
        self._load_store()

    def attach_store_path(self, store_path: Path) -> None:
        """Attach user-data oauth_state.json path if constructed before state_dir was bound."""
        with self._lock:
            if self.store_path is not None:
                return
            self.store_path = Path(store_path)
            self._load_store()
            if self.clients or self.refresh_tokens:
                self._save_store_locked()

    def record_invalid_client(
        self,
        client_id: str | None = None,
        *,
        account_id: str | None = None,
    ) -> None:
        now_mono = time.monotonic()
        with self._lock:
            self.last_invalid_client_at = now_mono
            self.last_invalid_client_id = client_id
            self.invalid_client_count += 1
            if account_id:
                self._invalid_client_at_by_account[account_id] = now_mono

    def invalid_client_at_for_account(self, account_id: str) -> float | None:
        """Return monotonic timestamp of an invalid_client attributed specifically to account_id."""
        with self._lock:
            return self._invalid_client_at_by_account.get(account_id)

    def set_event_listener(self, listener: Callable[[str, dict[str, Any]], None] | None) -> None:
        self.event_listener = listener

    def _emit(self, event: str, payload: dict[str, Any]) -> None:
        cb = self.event_listener
        if cb is None:
            return
        with contextlib.suppress(Exception):
            cb(event, payload)

    def _prune_locked(self, now: float) -> None:
        for tok, rec in list(self.tokens.items()):
            if rec.expires_at < now:
                self._record_expired_locked(tok, now)
                self.tokens.pop(tok, None)
        for tok, until in list(self._grace_access.items()):
            if until < now:
                self._grace_access.pop(tok, None)
                self._grace_clients.pop(tok, None)
        for rt, (_rec, until) in list(self._retired_refresh.items()):
            if until < now:
                self._retired_refresh.pop(rt, None)

    def _record_expired_locked(self, token: str, now: float) -> None:
        self._expired_fingerprints[_token_fingerprint(token)] = now
        while len(self._expired_fingerprints) > MAX_EXPIRED_FINGERPRINTS:
            oldest = next(iter(self._expired_fingerprints))
            self._expired_fingerprints.pop(oldest, None)

    def _load_store(self) -> None:
        if self.store_path is None or not self.store_path.is_file():
            return
        try:
            raw = json.loads(self.store_path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            self._emit("oauth/store_load_failed", {"error": str(exc)[:160]})
            return
        if not isinstance(raw, dict):
            self._emit("oauth/store_load_failed", {"error": "invalid_root_type"})
            return
        now = time.time()
        with self._lock:
            raw_clients = raw.get("clients")
            if isinstance(raw_clients, dict):
                for cid, entry in raw_clients.items():
                    if not isinstance(entry, dict):
                        continue
                    uris = entry.get("redirect_uris")
                    if not isinstance(uris, list) or not uris:
                        continue
                    self.clients[str(cid)] = OAuthClient(
                        client_id=str(entry.get("client_id") or cid),
                        client_secret=(
                            str(entry["client_secret"])
                            if entry.get("client_secret") is not None
                            else None
                        ),
                        redirect_uris=[str(u) for u in uris],
                        client_name=str(entry.get("client_name") or "MCP Client"),
                        grant_types=[
                            str(g)
                            for g in (
                                entry.get("grant_types")
                                or ["authorization_code", "refresh_token"]
                            )
                        ],
                        created_at=float(entry.get("created_at") or now),
                    )
            for key_name, target, require_unexpired in (
                ("tokens", self.tokens, True),
                ("refresh_tokens", self.refresh_tokens, False),
            ):
                entries = raw.get(key_name)
                if not isinstance(entries, list):
                    continue
                for entry in entries:
                    if not isinstance(entry, dict):
                        continue
                    access = str(entry.get("access_token") or "")
                    refresh = str(entry.get("refresh_token") or "")
                    client_id = str(entry.get("client_id") or "")
                    if not access or not refresh or client_id not in self.clients:
                        continue
                    expires_at = float(entry.get("expires_at") or 0.0)
                    if require_unexpired and expires_at < now:
                        self._record_expired_locked(access, now)
                        continue
                    rec = OAuthTokenRecord(
                        access_token=access,
                        refresh_token=refresh,
                        client_id=client_id,
                        scope=str(entry.get("scope") or "mcp"),
                        expires_at=expires_at,
                    )
                    if key_name == "tokens":
                        target[access] = rec
                    else:
                        target[refresh] = rec

            raw_retired = raw.get("retired_refresh")
            if isinstance(raw_retired, dict):
                for old_rt, item in raw_retired.items():
                    if not isinstance(item, dict):
                        continue
                    grace_until = float(item.get("grace_until") or 0.0)
                    rep = item.get("replacement")
                    if grace_until < now or not isinstance(rep, dict):
                        continue
                    cid = str(rep.get("client_id") or "")
                    if not cid or cid not in self.clients:
                        continue
                    rep_rec = OAuthTokenRecord(
                        access_token=str(rep.get("access_token") or ""),
                        refresh_token=str(rep.get("refresh_token") or ""),
                        client_id=cid,
                        scope=str(rep.get("scope") or "mcp"),
                        expires_at=float(rep.get("expires_at") or 0.0),
                    )
                    if rep_rec.access_token and rep_rec.refresh_token:
                        self._retired_refresh[str(old_rt)] = (rep_rec, grace_until)

            raw_grace = raw.get("grace_access")
            raw_gclients = raw.get("grace_clients") if isinstance(raw.get("grace_clients"), dict) else {}
            if isinstance(raw_grace, dict):
                for old_at, until_val in raw_grace.items():
                    until_f = float(until_val or 0.0)
                    if until_f >= now:
                        self._grace_access[str(old_at)] = until_f
                        if old_at in raw_gclients:
                            self._grace_clients[str(old_at)] = str(raw_gclients[old_at])

    def _save_store_locked(self) -> None:
        if self.store_path is None:
            return
        now = time.time()
        self._prune_locked(now)
        while len(self.clients) > MAX_STORED_OAUTH_CLIENTS:
            oldest_cid = next(iter(self.clients))
            self.clients.pop(oldest_cid, None)
        while len(self.tokens) > MAX_STORED_OAUTH_TOKENS:
            oldest_tok = next(iter(self.tokens))
            self.tokens.pop(oldest_tok, None)
        while len(self.refresh_tokens) > MAX_STORED_OAUTH_TOKENS:
            oldest_rt = next(iter(self.refresh_tokens))
            self.refresh_tokens.pop(oldest_rt, None)

        payload = {
            "version": 2,
            "updated_at": now,
            "clients": {cid: asdict(c) for cid, c in self.clients.items()},
            "tokens": [asdict(r) for r in self.tokens.values() if r.expires_at >= now],
            "refresh_tokens": [asdict(r) for r in self.refresh_tokens.values()],
            "retired_refresh": {
                rt: {"replacement": asdict(rec), "grace_until": until}
                for rt, (rec, until) in self._retired_refresh.items()
                if until >= now
            },
            "grace_access": {
                tok: until for tok, until in self._grace_access.items() if until >= now
            },
            "grace_clients": {
                tok: cid
                for tok, cid in self._grace_clients.items()
                if tok in self._grace_access
            },
        }
        parent = self.store_path.parent
        parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=parent,
                prefix=".oauth_state_",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = Path(fh.name)
                json.dump(payload, fh, ensure_ascii=True, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            with contextlib.suppress(OSError):
                os.chmod(tmp_path, 0o600)
            from gembridge.runtime import replace_file_with_retry

            replace_file_with_retry(tmp_path, self.store_path)
        except OSError as exc:
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    tmp_path.unlink(missing_ok=True)
            self._emit("oauth/store_save_failed", {"error": str(exc)[:160]})

    def ensure_worker_key(self, slot: str) -> str:
        if slot not in self.worker_keys:
            self.worker_keys[slot] = generate_capability_key()
        return self.worker_keys[slot]

    def _extract_bearer(self, authorization: str | None) -> str | None:
        if not authorization:
            return None
        parts = authorization.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
        return None

    def resolve_auth_context(
        self,
        authorization: str | None,
        query_token: str | None = None,
    ) -> tuple[str | None, str | None]:
        """Resolve (bearer_fingerprint, oauth_client_id) for cross-session task anchoring."""
        cand = self._extract_bearer(authorization) or query_token
        if not cand:
            return None, None
        now = time.time()
        with self._lock:
            self._prune_locked(now)
            rec = self.tokens.get(cand)
            if rec is not None:
                return f"oauth_at:{_token_fingerprint(cand)}", rec.client_id
            if cand in self._grace_access:
                return f"oauth_at:{_token_fingerprint(cand)}", self._grace_clients.get(cand)
            for slot, wkey in self.worker_keys.items():
                if constant_time_eq(cand, wkey):
                    return f"worker_key:{slot}", None
        if constant_time_eq(cand, self.hub_key):
            return None, None
        return f"bearer:{_token_fingerprint(cand)}", None

    def _validate_oauth_token(self, token: str | None) -> bool:
        if not token:
            return False
        now = time.time()
        with self._lock:
            self._prune_locked(now)
            for stored_token in self.tokens:
                if constant_time_eq(token, stored_token):
                    return True
            for grace_token in self._grace_access:
                if constant_time_eq(token, grace_token):
                    return True
        return False

    def diagnose_auth_failure(
        self,
        *,
        resource_path: str = "",
        query_token: str | None = None,
        authorization: str | None = None,
        has_path_key: bool = False,
    ) -> str:
        _ = resource_path
        bearer = self._extract_bearer(authorization)
        candidate = bearer or query_token
        if not candidate and not has_path_key:
            return "missing"
        if candidate and candidate.startswith("gb_at_"):
            now = time.time()
            fp = _token_fingerprint(candidate)
            with self._lock:
                self._prune_locked(now)
                if fp in self._expired_fingerprints:
                    return "expired_access_token"
            return "unknown_access_token"
        return "invalid_key"

    def validate_hub(
        self,
        path_key: str | None,
        *,
        query_token: str | None = None,
        authorization: str | None = None,
    ) -> bool:
        bearer = self._extract_bearer(authorization)
        for candidate in (path_key, query_token, bearer):
            if constant_time_eq(candidate, self.hub_key):
                return True
        return self._validate_oauth_token(bearer or query_token)

    def validate_worker(
        self,
        slot: str,
        path_key: str | None,
        *,
        query_token: str | None = None,
        authorization: str | None = None,
    ) -> bool:
        expected = self.worker_keys.get(slot)
        bearer = self._extract_bearer(authorization)
        for candidate in (path_key, query_token, bearer):
            if expected and constant_time_eq(candidate, expected):
                return True
            if constant_time_eq(candidate, self.hub_key):
                return True
        return self._validate_oauth_token(bearer or query_token)

    def validate_approval_key(self, provided: str | None) -> bool:
        return constant_time_eq(provided, self.hub_key)

    def validate_peer(
        self,
        provided_code: str | None,
        *,
        authorization: str | None = None,
    ) -> bool:
        if self.pairing_code and constant_time_eq(provided_code, self.pairing_code):
            return True
        bearer = self._extract_bearer(authorization)
        return constant_time_eq(bearer, self.hub_key)

    def register_client(
        self,
        *,
        redirect_uris: list[str],
        client_name: str = "MCP Client",
        grant_types: list[str] | None = None,
    ) -> OAuthClient:
        cleaned = [uri for uri in redirect_uris if _is_valid_redirect_uri(uri)]
        if not cleaned:
            raise ValueError("At least one valid http(s) redirect_uri is required.")
        client = OAuthClient(
            client_id=f"gb_{secrets.token_urlsafe(12)}",
            client_secret=secrets.token_urlsafe(24),
            redirect_uris=cleaned,
            client_name=client_name,
            grant_types=list(grant_types or ["authorization_code", "refresh_token"]),
        )
        with self._lock:
            self.clients[client.client_id] = client
            self._save_store_locked()
        self._emit(
            "oauth/register",
            {"client_id": client.client_id, "client_name": client.client_name[:80]},
        )
        return client

    def issue_auth_code(
        self,
        *,
        client_id: str,
        redirect_uri: str,
        scope: str = "mcp",
        code_challenge: str | None = None,
        code_challenge_method: str | None = None,
    ) -> OAuthAuthCode:
        with self._lock:
            client = self.clients.get(client_id)
        if client is None:
            raise ValueError("Unknown client_id.")
        if redirect_uri not in client.redirect_uris:
            raise ValueError("redirect_uri is not registered for this client.")
        code = secrets.token_urlsafe(24)
        rec = OAuthAuthCode(
            code=code,
            client_id=client_id,
            redirect_uri=redirect_uri,
            scope=scope,
            code_challenge=code_challenge,
            code_challenge_method=code_challenge_method or ("S256" if code_challenge else None),
            expires_at=time.time() + 300.0,
        )
        with self._lock:
            self.auth_codes[code] = rec
        return rec

    def _mint_tokens_locked(self, client_id: str, scope: str, *, save: bool = True) -> OAuthTokenRecord:
        access = f"gb_at_{secrets.token_urlsafe(24)}"
        refresh = f"gb_rt_{secrets.token_urlsafe(24)}"
        rec = OAuthTokenRecord(
            access_token=access,
            refresh_token=refresh,
            client_id=client_id,
            scope=scope,
            expires_at=time.time() + OAUTH_TOKEN_TTL_S,
        )
        self.tokens[access] = rec
        self.refresh_tokens[refresh] = rec
        if save:
            self._save_store_locked()
        return rec

    def _mint_tokens(self, client_id: str, scope: str) -> OAuthTokenRecord:
        with self._lock:
            return self._mint_tokens_locked(client_id, scope, save=True)

    def exchange_code(
        self,
        *,
        code: str,
        client_id: str,
        redirect_uri: str,
        code_verifier: str | None = None,
        client_authenticated: bool = False,
    ) -> OAuthTokenRecord:
        with self._lock:
            rec = self.auth_codes.pop(code, None)
        if rec is None or rec.expires_at < time.time():
            raise ValueError("Invalid or expired authorization code.")
        if not client_authenticated and not rec.code_challenge:
            raise ValueError("PKCE or client authentication is required.")
        if not constant_time_eq(rec.client_id, client_id) or rec.redirect_uri != redirect_uri:
            raise ValueError("Authorization code client/redirect mismatch.")
        if rec.code_challenge:
            if not code_verifier:
                raise ValueError("PKCE code_verifier is required.")
            if rec.code_challenge_method == "S256":
                digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
                computed = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
            elif rec.code_challenge_method == "plain":
                computed = code_verifier
            else:
                raise ValueError(f"Unsupported PKCE method: {rec.code_challenge_method}")
            if not constant_time_eq(computed, rec.code_challenge):
                raise ValueError("PKCE verification failed.")
        return self._mint_tokens(rec.client_id, rec.scope)

    def _refresh_with_meta(
        self,
        refresh_token: str,
        *,
        client_id: str | None = None,
        rotate_refresh: bool = True,
    ) -> tuple[OAuthTokenRecord, bool]:
        if not refresh_token:
            raise ValueError("Invalid refresh_token.")
        now = time.time()
        with self._lock:
            self._prune_locked(now)
            retired = self._retired_refresh.get(refresh_token)
            if retired is not None:
                replacement, grace_until = retired
                if grace_until >= now:
                    if client_id and not constant_time_eq(replacement.client_id, client_id):
                        raise ValueError("refresh_token client mismatch.")
                    seen = 0
                    curr = replacement
                    while seen < 5:
                        nxt = self._retired_refresh.get(curr.refresh_token)
                        if nxt is None or nxt[1] < now:
                            break
                        curr = nxt[0]
                        seen += 1
                    return curr, True

            old = self.refresh_tokens.get(refresh_token)
            if old is None:
                raise ValueError("Invalid refresh_token.")
            if client_id and not constant_time_eq(old.client_id, client_id):
                raise ValueError("refresh_token client mismatch.")

            self.tokens.pop(old.access_token, None)
            if not rotate_refresh:
                # RFC 6749 §6: confidential clients keep a stable refresh_token so delayed
                # multi-instance retries from connectors (e.g. Google MCP) never kill auth.
                new_rec = OAuthTokenRecord(
                    access_token=f"gb_at_{secrets.token_urlsafe(24)}",
                    refresh_token=refresh_token,
                    client_id=old.client_id,
                    scope=old.scope,
                    expires_at=now + OAUTH_TOKEN_TTL_S,
                )
                self.tokens[new_rec.access_token] = new_rec
                self.refresh_tokens[refresh_token] = new_rec
                if self.refresh_grace_s > 0:
                    grace_until = now + self.refresh_grace_s
                    self._grace_access[old.access_token] = grace_until
                    self._grace_clients[old.access_token] = old.client_id
                self._save_store_locked()
                return new_rec, False

            self.refresh_tokens.pop(refresh_token, None)
            new_rec = self._mint_tokens_locked(old.client_id, old.scope, save=False)
            if self.refresh_grace_s > 0:
                grace_until = now + self.refresh_grace_s
                self._retired_refresh[refresh_token] = (new_rec, grace_until)
                self._grace_access[old.access_token] = grace_until
                self._grace_clients[old.access_token] = old.client_id
            self._save_store_locked()
            return new_rec, False

    def refresh_access_token(
        self,
        refresh_token: str,
        *,
        client_id: str | None = None,
        rotate_refresh: bool = True,
    ) -> OAuthTokenRecord:
        rec, _ = self._refresh_with_meta(
            refresh_token,
            client_id=client_id,
            rotate_refresh=rotate_refresh,
        )
        return rec


def _is_valid_redirect_uri(uri: str) -> bool:
    parsed = urlparse(uri)
    return parsed.scheme in ("https", "http") and bool(parsed.netloc)


def _issuer_from_request(request: Request) -> str:
    proto = request.headers.get("x-forwarded-proto") or request.url.scheme
    host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
    return f"{proto}://{host}".rstrip("/")


issuer_from_request = _issuer_from_request


def _extract_client_credentials(
    request: Request,
    form: dict[str, str],
) -> tuple[str, str | None, bool]:
    header = request.headers.get("authorization") or ""
    if header.lower().startswith("basic "):
        try:
            decoded = base64.b64decode(header[6:].strip(), validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError("Malformed Basic Authorization header.") from exc
        cid_raw, sep, secret_raw = decoded.partition(":")
        if not sep:
            raise ValueError("Malformed Basic Authorization header.")
        cid, secret = unquote_plus(cid_raw), unquote_plus(secret_raw)
        form_cid = form.get("client_id")
        if form_cid and form_cid != cid:
            raise ValueError("client_id mismatch between Basic header and request body.")
        return cid, secret, True
    return form.get("client_id", ""), form.get("client_secret") or None, False


async def _parse_form_or_json(request: Request) -> dict[str, str]:
    raw = await request.body()
    ctype = (request.headers.get("content-type") or "").lower()
    if "application/json" in ctype:
        data = json.loads(raw.decode("utf-8") or "{}")
        return {str(k): str(v) for k, v in data.items()}
    parsed = parse_qs(raw.decode("utf-8"), keep_blank_values=True)
    return {k: vals[0] for k, vals in parsed.items() if vals}


def create_oauth_router(auth: CapabilityAuth) -> APIRouter:
    """Create FastAPI router with RFC 9728 / RFC 8414 / DCR OAuth 2.1 endpoints."""
    router = APIRouter()

    @router.get("/.well-known/oauth-protected-resource")
    @router.get("/.well-known/oauth-protected-resource/{resource_path:path}")
    async def protected_resource_metadata(request: Request, resource_path: str = "") -> JSONResponse:
        issuer = _issuer_from_request(request)
        resource = f"{issuer}/{resource_path.lstrip('/')}" if resource_path else issuer
        return JSONResponse(
            {
                "resource": resource,
                "authorization_servers": [issuer],
                "bearer_methods_supported": ["header", "query"],
                "scopes_supported": ["mcp"],
            }
        )

    @router.get("/.well-known/oauth-authorization-server")
    async def authorization_server_metadata(request: Request) -> JSONResponse:
        issuer = _issuer_from_request(request)
        return JSONResponse(
            {
                "issuer": issuer,
                "authorization_endpoint": f"{issuer}/authorize",
                "token_endpoint": f"{issuer}/token",
                "registration_endpoint": f"{issuer}/register",
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code", "refresh_token"],
                "code_challenge_methods_supported": ["S256", "plain"],
                "token_endpoint_auth_methods_supported": [
                    "none",
                    "client_secret_post",
                    "client_secret_basic",
                ],
                "scopes_supported": ["mcp"],
            }
        )

    @router.post("/register")
    async def register_client(request: Request) -> JSONResponse:
        body = await request.json()
        try:
            client = auth.register_client(
                redirect_uris=list(body.get("redirect_uris") or []),
                client_name=str(body.get("client_name") or "MCP Client"),
                grant_types=list(body.get("grant_types") or ["authorization_code", "refresh_token"]),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return JSONResponse(
            {
                "client_id": client.client_id,
                "client_secret": client.client_secret,
                "client_name": client.client_name,
                "redirect_uris": client.redirect_uris,
                "grant_types": client.grant_types,
                "response_types": ["code"],
            },
            status_code=201,
        )

    @router.get("/authorize", response_model=None)
    async def authorize_get(
        client_id: str,
        redirect_uri: str,
        state: str = "",
        scope: str = "mcp",
        code_challenge: str | None = None,
        code_challenge_method: str | None = None,
    ) -> RedirectResponse | HTMLResponse:
        if auth.auto_approve_oauth:
            try:
                code_rec = auth.issue_auth_code(
                    client_id=client_id,
                    redirect_uri=redirect_uri,
                    scope=scope,
                    code_challenge=code_challenge,
                    code_challenge_method=code_challenge_method,
                )
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            params = {"code": code_rec.code}
            if state:
                params["state"] = state
            auth._emit("oauth/authorize", {"client_id": client_id, "outcome": "auto"})
            sep = "&" if "?" in redirect_uri else "?"
            return RedirectResponse(f"{redirect_uri}{sep}{urlencode(params)}", status_code=302)

        client = auth.clients.get(client_id)
        if client is None or redirect_uri not in client.redirect_uris:
            raise HTTPException(status_code=400, detail="Invalid client_id or redirect_uri.")

        esc = html.escape
        page = (
            "<!doctype html><html lang='zh'><meta charset='utf-8'>"
            "<title>GemBridge OAuth 授权</title>"
            "<body style='font-family:sans-serif;max-width:420px;margin:60px auto;padding:20px'>"
            f"<h2>授权 {esc(client.client_name)} 连接 GemBridge</h2>"
            f"<p>回调地址：{esc(redirect_uri)}</p>"
            "<form method='post' action='/authorize'>"
            "<p>请输入授权口令（GemBridge Hub 密钥，即控制台 Hub 地址末尾的那串字符）：</p>"
            "<p><input type='password' name='access_key' autocomplete='off' required "
            "style='width:100%;padding:8px'></p>"
            f"<input type='hidden' name='client_id' value='{esc(client_id)}'>"
            f"<input type='hidden' name='redirect_uri' value='{esc(redirect_uri)}'>"
            f"<input type='hidden' name='state' value='{esc(state)}'>"
            f"<input type='hidden' name='scope' value='{esc(scope)}'>"
            f"<input type='hidden' name='code_challenge' value='{esc(code_challenge or '')}'>"
            f"<input type='hidden' name='code_challenge_method' value='{esc(code_challenge_method or '')}'>"
            "<button type='submit' style='padding:10px 20px;font-size:15px'>同意授权</button>"
            "</form></body></html>"
        )
        return HTMLResponse(page)

    @router.post("/authorize")
    async def authorize_post(request: Request) -> RedirectResponse:
        form = await _parse_form_or_json(request)
        if not auth.auto_approve_oauth and not auth.validate_approval_key(form.get("access_key")):
            auth._emit(
                "oauth/authorize",
                {"client_id": form.get("client_id", "") or None, "outcome": "denied"},
            )
            raise HTTPException(status_code=403, detail="授权口令不正确，已拒绝授权。")
        try:
            code_rec = auth.issue_auth_code(
                client_id=form.get("client_id", ""),
                redirect_uri=form.get("redirect_uri", ""),
                scope=form.get("scope") or "mcp",
                code_challenge=form.get("code_challenge") or None,
                code_challenge_method=form.get("code_challenge_method") or None,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        auth._emit(
            "oauth/authorize",
            {"client_id": form.get("client_id", "") or None, "outcome": "approved"},
        )
        params = {"code": code_rec.code}
        if form.get("state"):
            params["state"] = form["state"]
        redirect_uri = form["redirect_uri"]
        sep = "&" if "?" in redirect_uri else "?"
        return RedirectResponse(f"{redirect_uri}{sep}{urlencode(params)}", status_code=302)

    @router.post("/token")
    async def token_endpoint(request: Request) -> JSONResponse:
        form = await _parse_form_or_json(request)
        grant_type = form.get("grant_type", "")
        invalid_client = JSONResponse(
            {"error": "invalid_client", "error_description": "Client authentication failed."},
            status_code=401,
            headers={"WWW-Authenticate": 'Basic realm="gembridge"'},
        )
        try:
            client_id, client_secret, _ = _extract_client_credentials(request, form)
        except ValueError:
            auth.record_invalid_client(None)
            auth._emit(
                "oauth/token_failed",
                {"grant_type": grant_type, "client_id": None, "reason": "malformed_basic_auth"},
            )
            return invalid_client
        registered = auth.clients.get(client_id)
        client_authenticated = False
        if client_secret is not None:
            if registered is None or not constant_time_eq(client_secret, registered.client_secret):
                auth.record_invalid_client(client_id or None)
                auth._emit(
                    "oauth/token_failed",
                    {
                        "grant_type": grant_type,
                        "client_id": client_id or None,
                        "reason": "invalid_client",
                    },
                )
                return invalid_client
            client_authenticated = True
        elif client_id and registered is None:
            auth.record_invalid_client(client_id)
            auth._emit(
                "oauth/token_failed",
                {
                    "grant_type": grant_type,
                    "client_id": client_id,
                    "reason": "invalid_client",
                },
            )
            return invalid_client
        replayed = False
        try:
            if grant_type == "authorization_code":
                tok = auth.exchange_code(
                    code=form.get("code", ""),
                    client_id=client_id,
                    redirect_uri=form.get("redirect_uri", ""),
                    code_verifier=form.get("code_verifier") or None,
                    client_authenticated=client_authenticated,
                )
                auth._emit(
                    "oauth/token_issued",
                    {
                        "grant_type": grant_type,
                        "client_id": tok.client_id,
                        "expires_in": int(OAUTH_TOKEN_TTL_S),
                    },
                )
            elif grant_type == "refresh_token":
                tok, replayed = auth._refresh_with_meta(
                    form.get("refresh_token", ""),
                    client_id=client_id or None,
                    rotate_refresh=not client_authenticated,
                )
                auth._emit(
                    "oauth/token_refreshed",
                    {
                        "client_id": tok.client_id,
                        "replayed_within_grace": replayed,
                    },
                )
            else:
                raise ValueError(f"Unsupported grant_type: {grant_type!r}")
        except ValueError as exc:
            auth._emit(
                "oauth/token_failed",
                {
                    "grant_type": grant_type,
                    "client_id": client_id or None,
                    "reason": str(exc)[:120],
                },
            )
            return JSONResponse(
                {"error": "invalid_grant", "error_description": str(exc)},
                status_code=400,
            )
        return JSONResponse(
            {
                "access_token": tok.access_token,
                "token_type": "Bearer",
                "expires_in": max(1, int(tok.expires_at - time.time()))
                if replayed
                else int(OAUTH_TOKEN_TTL_S),
                "refresh_token": tok.refresh_token,
                "scope": tok.scope,
            }
        )

    return router
