"""Tests for OAuth 2.1 disk persistence, refresh grace window, auth logs, and persisted pause."""

from __future__ import annotations

import base64
import hashlib
import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from fastapi.testclient import TestClient

from gembridge.backends.local import LocalBackend
from gembridge.browser.account_lifecycle import pause_account, resume_account
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.browser.usage_ops import refresh_all_usage
from gembridge.core.models import AccountSlotConfig, AppConfig, WorkspaceRoot
from gembridge.core.security import redact_secrets
from gembridge.gateway import CapabilityAuth, GemBridgeHub, create_app
from gembridge.gateway.auth import DEFAULT_OAUTH_STORE_FILENAME
from gembridge.ui.server import ConfigStore, build_full_app

PUBLIC_HEADERS = {
    "Host": "mcp.example.com",
    "X-Forwarded-Proto": "https",
    "X-Forwarded-Host": "mcp.example.com",
}


def _rpc(method: str, params: dict[str, Any] | None = None, req_id: int = 1) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


def _pkce_pair() -> tuple[str, str]:
    verifier = "oauth-test-pkce-verifier-string-0123456789"
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
        .rstrip(b"=")
        .decode("ascii")
    )
    return verifier, challenge


async def _issue_oauth_pair(
    client: httpx.AsyncClient,
    *,
    hub_key: str,
    redirect: str = "https://gemini.google.com/oauth/callback",
    client_name: str = "Gemini",
) -> tuple[str, str, str, str]:
    reg = (
        await client.post(
            "/register",
            json={"client_name": client_name, "redirect_uris": [redirect]},
            headers=PUBLIC_HEADERS,
        )
    )
    assert reg.status_code == 201
    cid = reg.json()["client_id"]
    secret = reg.json()["client_secret"]
    verifier, challenge = _pkce_pair()
    approved = await client.post(
        "/authorize",
        data={
            "client_id": cid,
            "redirect_uri": redirect,
            "state": "s1",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "access_key": hub_key,
        },
        headers=PUBLIC_HEADERS,
        follow_redirects=False,
    )
    assert approved.status_code == 302
    code = parse_qs(urlparse(approved.headers["location"]).query)["code"][0]
    basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
    tok = await client.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect,
            "code_verifier": verifier,
        },
        headers={"Authorization": f"Basic {basic}", **PUBLIC_HEADERS},
    )
    assert tok.status_code == 200
    body = tok.json()
    return cid, secret, body["access_token"], body["refresh_token"]


async def test_oauth_persists_across_restart_and_refresh_after_access_expiry(
    tmp_path: Path,
) -> None:
    be = LocalBackend([WorkspaceRoot(root_id="r", path=str(tmp_path), is_primary=True)])
    state_dir = tmp_path / "state"
    hub_key = "hub-persist-key"
    store_path = state_dir / DEFAULT_OAUTH_STORE_FILENAME

    auth1 = CapabilityAuth(hub_key=hub_key, store_path=store_path)
    hub1 = GemBridgeHub({"local": be}, auth=auth1, state_dir=state_dir)
    app1 = create_app(hub1)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app1), base_url="https://mcp.example.com"
    ) as client1:
        cid, secret, access1, refresh1 = await _issue_oauth_pair(client1, hub_key=hub_key)

    assert store_path.is_file()

    # Simulate restart while access token is still valid.
    auth2 = CapabilityAuth(hub_key=hub_key, store_path=store_path)
    hub2 = GemBridgeHub({"local": be}, auth=auth2, state_dir=state_dir)
    app2 = create_app(hub2)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app2), base_url="https://mcp.example.com"
    ) as client2:
        ok = await client2.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access1}", **PUBLIC_HEADERS},
        )
        assert ok.status_code == 200

    # Simulate restart after the 1h access token expired; refresh_token must still work.
    persisted = json.loads(store_path.read_text(encoding="utf-8"))
    for entry in persisted["tokens"]:
        entry["expires_at"] = time.time() - 10.0
    for entry in persisted["refresh_tokens"]:
        entry["expires_at"] = time.time() - 10.0
    store_path.write_text(json.dumps(persisted), encoding="utf-8")

    auth3 = CapabilityAuth(hub_key=hub_key, store_path=store_path)
    hub3 = GemBridgeHub({"local": be}, auth=auth3, state_dir=state_dir)
    app3 = create_app(hub3)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app3), base_url="https://mcp.example.com"
    ) as client3:
        expired = await client3.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access1}", **PUBLIC_HEADERS},
        )
        assert expired.status_code == 401

        basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
        refreshed = await client3.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": refresh1},
            headers={"Authorization": f"Basic {basic}", **PUBLIC_HEADERS},
        )
        assert refreshed.status_code == 200
        access2 = refreshed.json()["access_token"]
        assert access2 != access1

        ok2 = await client3.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access2}", **PUBLIC_HEADERS},
        )
        assert ok2.status_code == 200

        bad_path = await client3.post(
            "/mcp/hub/wrong-secret-key-xyz",
            json=_rpc("tools/list"),
            headers=PUBLIC_HEADERS,
        )
        assert bad_path.status_code == 401

    log_text = (state_dir / "logs" / "flight.jsonl").read_text(encoding="utf-8")
    assert access1 not in log_text
    assert access2 not in log_text
    assert refresh1 not in log_text
    assert secret not in log_text
    assert "wrong-secret-key-xyz" not in log_text
    events = [json.loads(line) for line in log_text.splitlines() if line.strip()]
    names = {ev["event"] for ev in events}
    assert {"oauth/register", "oauth/authorize", "oauth/token_issued", "oauth/token_refreshed", "auth/401"} <= names
    reasons = {(ev["data"].get("resource"), ev["data"].get("reason")) for ev in events if ev["event"] == "auth/401"}
    assert ("/mcp", "expired_access_token") in reasons
    assert ("/mcp/hub", "invalid_key") in reasons
    await be.close()


async def test_refresh_grace_window_and_client_mismatch(tmp_path: Path) -> None:
    be = LocalBackend([WorkspaceRoot(root_id="r", path=str(tmp_path), is_primary=True)])
    state_dir = tmp_path / "state"
    hub_key = "hub-grace-key"
    auth = CapabilityAuth(
        hub_key=hub_key,
        store_path=state_dir / DEFAULT_OAUTH_STORE_FILENAME,
        refresh_grace_s=60.0,
    )
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=state_dir)
    app = create_app(hub)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.example.com"
    ) as client:
        cid1, secret1, access1, refresh1 = await _issue_oauth_pair(client, hub_key=hub_key, client_name="C1")
        cid2, secret2, _a2, _r2 = await _issue_oauth_pair(client, hub_key=hub_key, client_name="C2")
        basic1 = base64.b64encode(f"{cid1}:{secret1}".encode()).decode()
        basic2 = base64.b64encode(f"{cid2}:{secret2}".encode()).decode()

        r1 = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": refresh1},
            headers={"Authorization": f"Basic {basic1}", **PUBLIC_HEADERS},
        )
        assert r1.status_code == 200
        access2, refresh2 = r1.json()["access_token"], r1.json()["refresh_token"]
        # Confidential clients reuse a stable refresh_token (RFC 6749 §6).
        assert refresh2 == refresh1

        # Delayed retry from another backend instance still works even after grace expires.
        auth._grace_access[access1] = time.time() - 1.0
        r1_delayed = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": refresh1},
            headers={"Authorization": f"Basic {basic1}", **PUBLIC_HEADERS},
        )
        assert r1_delayed.status_code == 200
        access3 = r1_delayed.json()["access_token"]
        assert r1_delayed.json()["refresh_token"] == refresh1

        # Wrong client cannot use another client's refresh token.
        mismatch = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "refresh_token": refresh1},
            headers={"Authorization": f"Basic {basic2}", **PUBLIC_HEADERS},
        )
        assert mismatch.status_code == 400

        # Expired grace access token is rejected while latest token works.
        old_access_rejected = await client.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access1}", **PUBLIC_HEADERS},
        )
        assert old_access_rejected.status_code == 401
        # Most recent grace access token (access2) remains valid during grace window.
        grace_ok = await client.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access2}", **PUBLIC_HEADERS},
        )
        assert grace_ok.status_code == 200
        new_access_still_ok = await client.post(
            "/mcp",
            json=_rpc("tools/list"),
            headers={"Authorization": f"Bearer {access3}", **PUBLIC_HEADERS},
        )
        assert new_access_still_ok.status_code == 200

        # Unauthenticated (public) client refresh still rotates with grace replay protection.
        pub_reg = (
            await client.post(
                "/register",
                json={"client_name": "Pub", "redirect_uris": ["https://gemini.google.com/oauth/callback"]},
                headers=PUBLIC_HEADERS,
            )
        ).json()
        pub_cid = pub_reg["client_id"]
        verifier, challenge = _pkce_pair()
        pub_auth = await client.post(
            "/authorize",
            data={
                "client_id": pub_cid,
                "redirect_uri": "https://gemini.google.com/oauth/callback",
                "state": "p1",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "access_key": hub_key,
            },
            headers=PUBLIC_HEADERS,
            follow_redirects=False,
        )
        pub_code = parse_qs(urlparse(pub_auth.headers["location"]).query)["code"][0]
        pub_tok = (
            await client.post(
                "/token",
                data={
                    "grant_type": "authorization_code",
                    "code": pub_code,
                    "client_id": pub_cid,
                    "redirect_uri": "https://gemini.google.com/oauth/callback",
                    "code_verifier": verifier,
                },
                headers=PUBLIC_HEADERS,
            )
        ).json()
        pub_rt1 = pub_tok["refresh_token"]
        pub_r1 = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "client_id": pub_cid, "refresh_token": pub_rt1},
            headers=PUBLIC_HEADERS,
        )
        assert pub_r1.status_code == 200
        pub_rt2 = pub_r1.json()["refresh_token"]
        assert pub_rt2 != pub_rt1
        pub_replay = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "client_id": pub_cid, "refresh_token": pub_rt1},
            headers=PUBLIC_HEADERS,
        )
        assert pub_replay.status_code == 200 and pub_replay.json()["refresh_token"] == pub_rt2
        auth._retired_refresh[pub_rt1] = (auth._retired_refresh[pub_rt1][0], time.time() - 1.0)
        pub_expired = await client.post(
            "/token",
            data={"grant_type": "refresh_token", "client_id": pub_cid, "refresh_token": pub_rt1},
            headers=PUBLIC_HEADERS,
        )
        assert pub_expired.status_code == 400

    log_text = (state_dir / "logs" / "flight.jsonl").read_text(encoding="utf-8")
    events = [json.loads(line) for line in log_text.splitlines() if line.strip()]
    assert any(ev["event"] == "oauth/token_refreshed" and ev["data"]["replayed_within_grace"] for ev in events)
    assert any(ev["event"] == "oauth/token_failed" for ev in events)
    await be.close()


def test_corrupt_oauth_store_and_redaction(tmp_path: Path) -> None:
    store = tmp_path / DEFAULT_OAUTH_STORE_FILENAME
    store.write_text("{bad json", encoding="utf-8")
    seen: list[tuple[str, dict[str, Any]]] = []
    auth = CapabilityAuth(
        hub_key="hub-k",
        store_path=store,
        event_listener=lambda ev, data: seen.append((ev, data)),
    )
    assert auth.clients == {}
    assert any(ev == "oauth/store_load_failed" for ev, _ in seen)

    sample = "leaked gb_at_abcdefghijklmnopqrstuvwxyz0123 and gb_rt_0123456789abcdefghijklmnop"
    masked = redact_secrets(sample)
    assert "gb_at_" not in masked
    assert "gb_rt_" not in masked
    assert "[REDACTED_GB_OAUTH_TOKEN]" in masked


async def test_paused_state_persists_and_refresh_all_usage_skips_paused(
    tmp_path: Path, monkeypatch: Any
) -> None:
    sdir = tmp_path / "app"
    cfg_store = ConfigStore(sdir)
    cfg = AppConfig(
        hub_key="ui-pause-key",
        accounts=[
            AccountSlotConfig(account_id="account-1", email="a1@example.com", paused=True),
            AccountSlotConfig(account_id="account-2", email="a2@example.com", paused=False),
        ],
    )
    cfg_store.save(cfg)

    be = LocalBackend([WorkspaceRoot(root_id="r", path=str(tmp_path), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key=cfg.hub_key), state_dir=sdir)
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    for acct in cfg.accounts:
        pool.register_account(acct)

    assert pool.slots["account-1"].paused is True
    assert pool.slots["account-2"].paused is False

    refreshed_ids: list[str] = []

    class _FakeSnap:
        def __init__(self, aid: str) -> None:
            self.aid = aid

        def to_dict(self) -> dict[str, Any]:
            return {"ok": True, "aid": self.aid}

    async def _fake_refresh(_pool: Any, aid: str, *, wake_if_hibernated: bool = False) -> _FakeSnap:
        _ = wake_if_hibernated
        refreshed_ids.append(aid)
        return _FakeSnap(aid)

    monkeypatch.setattr("gembridge.browser.usage_ops.refresh_usage", _fake_refresh)
    res_skip = await refresh_all_usage(pool, wake_if_hibernated=True)
    assert refreshed_ids == ["account-2"]
    assert set(res_skip) == {"account-2"}

    refreshed_ids.clear()
    await refresh_all_usage(pool, wake_if_hibernated=True, skip_paused=False)
    assert refreshed_ids == ["account-1", "account-2"]

    # Pause/resume lifecycle keeps config.paused in sync and API persists to disk.
    await pause_account("account-2", pool=pool, hub=hub, notice="paused")
    assert pool.slots["account-2"].config.paused is True
    await resume_account("account-2", pool=pool, hub=hub)
    assert pool.slots["account-2"].config.paused is False

    app = build_full_app(
        hub,
        worker_pool=pool,
        config_store=cfg_store,
        enable_scheduler=False,
    )
    with TestClient(app, base_url="http://127.0.0.1:18765", client=("127.0.0.1", 50000)) as tc:
        r_pause = tc.post("/api/accounts/account-2/pause", json={"paused": True})
        assert r_pause.status_code == 200
        assert cfg_store.load().accounts[1].paused is True
        r_resume = tc.post("/api/accounts/account-2/pause", json={"paused": False})
        assert r_resume.status_code == 200
        assert cfg_store.load().accounts[1].paused is False
    await be.close()
