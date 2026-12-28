"""Regression tests for the public-tunnel security and /mcp integration findings."""

from __future__ import annotations

import base64
import hashlib
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx

from gembridge import cli
from gembridge.backends import LocalBackend
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.core import AppConfig, TunnelConfig, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.tunnels import (
    CloudflareNamedTunnel,
    TunnelManager,
    detect_cloudflared_local_ports,
    probe_existing_tunnel,
)
from gembridge.ui import ConfigStore, build_full_app

HUB_KEY = "hub-key-super-secret"
PUBLIC_HEADERS = {
    "Host": "mcp.shiningsugar.shop",
    "CF-Connecting-IP": "203.0.113.9",
    "X-Forwarded-For": "203.0.113.9",
    "X-Forwarded-Proto": "https",
}


def _rpc(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}


def _make_app(tmp_path: Path, *, auto_approve: bool = False):
    ws = tmp_path / "ws"
    ws.mkdir(exist_ok=True)
    be = LocalBackend([WorkspaceRoot(root_id="w", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key=HUB_KEY, auto_approve_oauth=auto_approve)
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")
    store = ConfigStore(tmp_path / "state")
    store.save(AppConfig(hub_key=HUB_KEY))
    app = build_full_app(
        hub,
        config_store=store,
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )
    return app, hub, be, store


async def test_console_is_loopback_only_and_never_leaks_key(tmp_path: Path) -> None:
    app, hub, be, _ = _make_app(tmp_path)
    forbidden = ["/", "/static/app.js", "/api/overview", "/api/doctor", "/api/accounts", "/docs", "/openapi.json"]

    # 1. Requests relayed through cloudflared (forward headers + public Host) are rejected.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.shiningsugar.shop"
    ) as pub:
        for path in forbidden:
            resp = await pub.get(path, headers=PUBLIC_HEADERS)
            assert resp.status_code == 403, path
            assert HUB_KEY not in resp.text
        assert (await pub.post("/api/config/rotate-key", json={}, headers=PUBLIC_HEADERS)).status_code == 403

    # 2. Even with no proxy headers, a non-loopback Host header is rejected.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://mcp.shiningsugar.shop"
    ) as host_only:
        assert (await host_only.get("/api/overview")).status_code == 403

    # 3. A non-loopback peer address is rejected even with a loopback Host header.
    remote_peer = httpx.ASGITransport(app=app, client=("203.0.113.5", 4242))
    async with httpx.AsyncClient(transport=remote_peer, base_url="http://127.0.0.1:18765") as remote:
        assert (await remote.get("/api/overview")).status_code == 403
        health = await remote.get("/health")
        assert health.status_code == 200
        body = health.json()
        assert body["status"] == "ok" and body["service"] == "gembridge"
        assert "workspaces" not in body and "pending_tasks" not in body

    # 4. WebSocket console stream is closed for public callers.
    sent: list[dict[str, Any]] = []

    async def _send(message: dict[str, Any]) -> None:
        sent.append(message)

    async def _receive() -> dict[str, Any]:
        return {"type": "websocket.connect"}

    scope = {
        "type": "websocket",
        "path": "/ws/events",
        "headers": [(b"host", b"mcp.shiningsugar.shop"), (b"cf-connecting-ip", b"203.0.113.9")],
        "client": ("127.0.0.1", 1),
    }
    await app(scope, _receive, _send)
    assert sent and sent[0]["type"] == "websocket.close"

    # 5. Local console still works and shows full details + all copyable URLs.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as local:
        assert (await local.get("/")).status_code == 200
        ov = (await local.get("/api/overview")).json()
        assert ov["mcp_url"].endswith("/mcp")
        assert ov["direct_url"].endswith(f"/mcp/{HUB_KEY}")
        assert (await local.get("/health")).json()["workspaces"] == ["local"]
    await be.close()
    _ = hub


async def test_standard_mcp_root_routes_and_discovery_header(tmp_path: Path) -> None:
    app, _, be, _ = _make_app(tmp_path)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.shiningsugar.shop"
    ) as client:
        # Unauthenticated -> 401 with RFC 9728 discovery header
        r401 = await client.post("/mcp", json=_rpc("initialize"), headers=PUBLIC_HEADERS)
        assert r401.status_code == 401
        assert r401.headers["www-authenticate"] == (
            'Bearer resource_metadata="https://mcp.shiningsugar.shop'
            '/.well-known/oauth-protected-resource/mcp"'
        )
        meta = await client.get("/.well-known/oauth-protected-resource/mcp", headers=PUBLIC_HEADERS)
        assert meta.status_code == 200 and meta.json()["resource"].endswith("/mcp")

        # ?token= , /mcp/<key> and Bearer all reach the hub
        for kwargs in (
            {"url": f"/mcp?token={HUB_KEY}"},
            {"url": f"/mcp/{HUB_KEY}"},
            {"url": "/mcp", "headers": {"Authorization": f"Bearer {HUB_KEY}", **PUBLIC_HEADERS}},
        ):
            url = kwargs.pop("url")
            hdrs = kwargs.pop("headers", PUBLIC_HEADERS)
            init = await client.post(url, json=_rpc("initialize"), headers=hdrs)
            assert init.status_code == 200, url
            tools = await client.post(url, json=_rpc("tools/list"), headers=hdrs)
            # /mcp web alias hides dispatch_autonomous_mission while exposing Pipeline-2 tools (18)
            pub_tools = tools.json()["result"]["tools"]
            assert len(pub_tools) == 18
            assert "dispatch_autonomous_mission" not in {t["name"] for t in pub_tools}

        # Wrong path key but valid Bearer still succeeds; wrong everything fails.
        ok = await client.post(
            "/mcp/wrong", json=_rpc("ping"), headers={"Authorization": f"Bearer {HUB_KEY}", **PUBLIC_HEADERS}
        )
        assert ok.status_code == 200
        assert (await client.post("/mcp/wrong", json=_rpc("ping"), headers=PUBLIC_HEADERS)).status_code == 401

        # DELETE / GET semantics, and existing /mcp/hub routes are not shadowed by /mcp/{key}
        assert (await client.delete(f"/mcp?token={HUB_KEY}", headers=PUBLIC_HEADERS)).status_code == 204
        assert (await client.get(f"/mcp?token={HUB_KEY}", headers=PUBLIC_HEADERS)).status_code == 405
        assert (await client.get("/mcp", headers=PUBLIC_HEADERS)).status_code == 401
        hub_route = await client.post(f"/mcp/hub/{HUB_KEY}", json=_rpc("ping"), headers=PUBLIC_HEADERS)
        assert hub_route.status_code == 200
        bad_hub = await client.post("/mcp/hub", json=_rpc("ping"), headers=PUBLIC_HEADERS)
        assert bad_hub.status_code == 401
        assert bad_hub.headers["www-authenticate"].endswith('oauth-protected-resource/mcp/hub"')
    await be.close()


async def test_oauth_basic_auth_and_consent_gate(tmp_path: Path) -> None:
    app, _, be, _ = _make_app(tmp_path)
    redirect = "https://gemini.google.com/oauth/callback"
    verifier = "v" * 48
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.shiningsugar.shop"
    ) as client:
        reg = (
            await client.post(
                "/register",
                json={"client_name": "Gemini", "redirect_uris": [redirect]},
                headers=PUBLIC_HEADERS,
            )
        ).json()
        cid, secret = reg["client_id"], reg["client_secret"]
        params = {
            "client_id": cid,
            "redirect_uri": redirect,
            "state": "s1",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        form = {**params, "access_key": ""}

        # The consent page is public, but approval requires the hub key.
        page = await client.get("/authorize", params=params, headers=PUBLIC_HEADERS)
        assert page.status_code == 200 and "access_key" in page.text
        denied = await client.post("/authorize", data=form, headers=PUBLIC_HEADERS, follow_redirects=False)
        assert denied.status_code == 403
        form["access_key"] = "wrong"
        assert (await client.post("/authorize", data=form, headers=PUBLIC_HEADERS)).status_code == 403
        form["access_key"] = HUB_KEY
        approved = await client.post("/authorize", data=form, headers=PUBLIC_HEADERS, follow_redirects=False)
        assert approved.status_code == 302
        code = parse_qs(urlparse(approved.headers["location"]).query)["code"][0]

        basic = base64.b64encode(f"{cid}:{secret}".encode()).decode()
        token_form = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect,
            "code_verifier": verifier,
        }
        # Wrong secret via client_secret_basic -> 401 invalid_client
        bad_basic = base64.b64encode(f"{cid}:nope".encode()).decode()
        bad = await client.post(
            "/token", data=token_form, headers={"Authorization": f"Basic {bad_basic}", **PUBLIC_HEADERS}
        )
        assert bad.status_code == 401 and bad.json()["error"] == "invalid_client"
        # (failed client auth must not burn the code before authentication succeeds)
        good = await client.post(
            "/token", data=token_form, headers={"Authorization": f"Basic {basic}", **PUBLIC_HEADERS}
        )
        assert good.status_code == 200
        access = good.json()["access_token"]
        mcp = await client.post(
            "/mcp", json=_rpc("tools/list"), headers={"Authorization": f"Bearer {access}", **PUBLIC_HEADERS}
        )
        assert mcp.status_code == 200 and len(mcp.json()["result"]["tools"]) == 18

        # client_secret_post still works; public client WITHOUT PKCE and secret is refused
        nopkce_form = {**form, "code_challenge": "", "code_challenge_method": ""}
        code2 = parse_qs(
            urlparse(
                (await client.post("/authorize", data=nopkce_form, headers=PUBLIC_HEADERS, follow_redirects=False))
                .headers["location"]
            ).query
        )["code"][0]
        refused = await client.post(
            "/token",
            data={"grant_type": "authorization_code", "code": code2, "client_id": cid, "redirect_uri": redirect},
            headers=PUBLIC_HEADERS,
        )
        assert refused.status_code == 400
    await be.close()


async def test_named_tunnel_reuses_system_service_without_spawning() -> None:
    spawned: list[list[str]] = []

    async def spawner(argv, env):
        spawned.append(list(argv))
        raise AssertionError("must not spawn a process when reusing the system tunnel")

    seen: dict[str, Any] = {}

    async def probe_online(host, *, expected_instance_id=None):
        seen["host"], seen["instance"] = host, expected_instance_id
        return "online", "ok"

    tunnel = CloudflareNamedTunnel(
        "http://127.0.0.1:8786",
        TunnelConfig(mode="cloudflare_named", hostname="https://mcp.shiningsugar.shop/"),
        binary="cloudflared",
        spawner=spawner,
        reuse_probe=probe_online,
        instance_id_provider=lambda: "abc123",
    )
    status = await tunnel.start()
    assert status.running and status.public_url == "https://mcp.shiningsugar.shop"
    assert status.protocol == "system" and "复用" in (status.note or "")
    assert seen == {"host": "mcp.shiningsugar.shop", "instance": "abc123"}
    assert not spawned
    await tunnel.stop()  # must not kill the system-managed tunnel
    assert not tunnel.status().running

    async def probe_502(host, *, expected_instance_id=None):
        return "wrong_port", "HTTP 502"

    wrong = CloudflareNamedTunnel(
        "http://127.0.0.1:18765",
        TunnelConfig(mode="cloudflare_named", hostname="mcp.shiningsugar.shop"),
        binary="cloudflared",
        spawner=spawner,
        reuse_probe=probe_502,
    )
    bad = await wrong.start()
    assert not bad.running and "18765" in (bad.error or "") and "端口" in (bad.error or "")
    assert not spawned

    # With a token we do start our own process.
    async def token_spawner(argv, env):
        spawned.append(list(argv))

        class _P:
            returncode = None

            def terminate(self) -> None:
                return

            async def wait(self) -> int:
                return 0

        return _P()

    own = CloudflareNamedTunnel(
        "http://127.0.0.1:8786",
        TunnelConfig(mode="cloudflare_named", hostname="mcp.shiningsugar.shop", token="tok"),
        binary="cloudflared",
        spawner=token_spawner,
        udp_probe=lambda: True,
    )
    assert (await own.start()).running and spawned and "tok" in spawned[0]

    # TunnelManager wires the instance-id provider into the named tunnel.
    mgr = TunnelManager("http://127.0.0.1:8786", reuse_probe=probe_online)
    mgr.instance_id_provider = lambda: "zzz"
    st = await mgr.start(TunnelConfig(mode="cloudflare_named", hostname="mcp.shiningsugar.shop"))
    assert st.running and seen["instance"] == "zzz"


async def test_probe_existing_tunnel_states() -> None:
    def make(status: int, payload: Any = None) -> httpx.MockTransport:
        return httpx.MockTransport(lambda req: httpx.Response(status, json=payload))

    ok = {"status": "ok", "service": "gembridge", "instance_id": "me"}
    assert (await probe_existing_tunnel("h", expected_instance_id="me", transport=make(200, ok)))[0] == "online"
    assert (await probe_existing_tunnel("h", expected_instance_id="other", transport=make(200, ok)))[0] == "mismatch"
    assert (await probe_existing_tunnel("h", transport=make(200, {"hello": 1})))[0] == "mismatch"
    assert (await probe_existing_tunnel("h", transport=make(502)))[0] == "wrong_port"
    assert (await probe_existing_tunnel("h", transport=make(404)))[0] == "mismatch"

    def boom(_req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    assert (await probe_existing_tunnel("h", transport=httpx.MockTransport(boom)))[0] == "unreachable"


async def test_listen_port_detection_precedence_and_api(tmp_path: Path) -> None:
    one = tmp_path / "one.yml"
    one.write_text("ingress:\n  - hostname: a.example.com\n    service: http://127.0.0.1:8786\n  - service: http_status:404\n", encoding="utf-8")
    two = tmp_path / "two.yml"
    two.write_text("ingress:\n  - service: http://localhost:3000\n  - service: http://127.0.0.1:8786\n", encoding="utf-8")
    assert 8786 in detect_cloudflared_local_ports((one,))
    assert {3000, 8786} <= set(detect_cloudflared_local_ports((two,)))

    cfg = AppConfig()
    assert cli.resolve_listen_port(cfg, detected_ports=[8786], env={}) == 8786
    assert cli.resolve_listen_port(cfg, detected_ports=[8786, 3000], env={}) == cfg.listen_port  # ambiguous
    assert cli.resolve_listen_port(cfg, detected_ports=[8786], env={"GEMBRIDGE_PORT": "9000"}) == 9000
    assert cli.resolve_listen_port(cfg, cli_port=7777, detected_ports=[8786], env={"GEMBRIDGE_PORT": "9000"}) == 7777
    locked = AppConfig(listen_port=19000, listen_port_locked=True)
    assert cli.resolve_listen_port(locked, detected_ports=[8786], env={}) == 19000

    # Bootstrap persists the resolved port and hands it to the tunnel manager.
    state = tmp_path / "bootstrap_state"
    cfg2, store2, _, tunnel_mgr, _ = cli._bootstrap_runtime(
        tmp_path / "ws", state_dir=state, port_override=8786, detected_ports=[]
    )
    assert cfg2.listen_port == 8786 and store2.load().listen_port == 8786
    assert tunnel_mgr.local_url.endswith(":8786")

    # UI API stores a user-locked port; invalid ports are rejected.
    app, _, be, store = _make_app(tmp_path)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as client:
        res = await client.post("/api/config/listen", json={"port": 8786})
        assert res.status_code == 200 and res.json()["restart_required"] is True
        saved = store.load()
        assert saved.listen_port == 8786 and saved.listen_port_locked is True
        assert (await client.post("/api/config/listen", json={"port": 80})).status_code == 422
        ov = (await client.get("/api/overview")).json()
        assert ov["listen_port"] == 8786 and ov["running_port"] == 18765
    await be.close()
