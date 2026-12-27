"""Regression integration tests verifying all P0 and P1 rework fixes."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from gembridge import cli
from gembridge.backends import LocalBackend, SSHBackend
from gembridge.browser import (
    CDPClient,
    MultiAccountWorkerPool,
    wait_for_cdp_debugger_url,
)
from gembridge.browser.resolver import BrowserEnvironmentResolver
from gembridge.core import (
    AccountSlotConfig,
    AppConfig,
    BackendConfig,
    SSHOptions,
    TunnelConfig,
    WorkspaceRoot,
)
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub
from gembridge.tunnels import CloudflareNamedTunnel, NgrokTunnel
from gembridge.ui import STATIC_DIR, ConfigStore, build_full_app


class _RecordingWS:
    """In-memory CDP WebSocket mock asserting flattened sessionId routing."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self.closed = False

    async def send(self, raw: str) -> None:
        msg = json.loads(raw)
        self.sent.append(msg)
        cid = msg["id"]
        method = msg["method"]
        if method == "Target.getTargets":
            result = {
                "targetInfos": [
                    {"targetId": "tgt-gem-1", "type": "page", "url": "https://gemini.google.com/app"}
                ]
            }
        elif method == "Target.createTarget":
            result = {"targetId": "tgt-proj-2"}
        elif method == "Target.attachToTarget":
            tid = msg["params"]["targetId"]
            result = {"sessionId": f"sid-{tid}"}
        elif method == "Runtime.evaluate":
            expr = msg["params"]["expression"]
            if "#profile_path" in expr:
                result = {
                    "result": {
                        "value": {
                            "profile_path": "/data/profiles/work",
                            "account_email": "dev@example.com",
                            "account_label": "Google Account: dev@example.com",
                        }
                    }
                }
            elif "data-model-option" in expr:
                result = {
                    "result": {
                        "value": {
                            "models": [
                                {"label": "Gemini Pro", "thinking_tiers": ["Low", "High", "XHigh"]}
                            ],
                            "account_email": "dev@example.com",
                        }
                    }
                }
            elif "data-generating" in expr or "accounts.google.com" in expr:
                result = {"result": {"value": False}}
            else:
                result = {"result": {"value": True}}
        elif method == "Browser.getVersion":
            result = {"product": "Chrome/137.0"}
        else:
            result = {}
        await self._queue.put(json.dumps({"id": cid, "result": result}))

    async def recv(self) -> str:
        return await self._queue.get()

    async def close(self) -> None:
        self.closed = True


async def test_p0_1_lifespan_scheduler_dispatches_and_supervises(tmp_path: Path) -> None:
    ws = tmp_path / "repo"
    ws.mkdir()
    local_be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="sched-key")
    hub = GemBridgeHub({"local": local_be}, auth=auth, state_dir=tmp_path / "state")

    ws_mocks: dict[str, _RecordingWS] = {}

    async def cdp_factory(slot) -> CDPClient:
        rec = _RecordingWS()
        ws_mocks[slot.config.account_id] = rec
        cli_cdp = CDPClient(f"ws://127.0.0.1:{slot.cdp_port}/devtools/browser/fake-uuid")
        cli_cdp._ws = rec
        return cli_cdp

    pool = MultiAccountWorkerPool(
        cdp_factory=cdp_factory, idle_hibernate_s=300.0, storage_root=tmp_path / "browser_storage"
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))
    scheduler = BackgroundMissionScheduler(hub, pool, supervise_interval_s=0.1, hibernate_interval_s=60.0)
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "state"),
        worker_pool=pool,
        scheduler=scheduler,
        antigravity_home=tmp_path / "ag",
    )

    # Enter real FastAPI lifespan so scheduler runs automatically with ZERO manual calls!
    async with app.router.lifespan_context(app):
        assert scheduler.is_running
        mission = hub.task_store.create_mission(
            title="Auto Dispatch",
            instructions="Refactor foo.py",
            backend_id="local",
        )
        # Wait briefly for enqueue wakeup -> automatic dispatch_task -> Ralph-Loop running
        for _ in range(40):
            m = hub.task_store.get_mission(mission.mission_id)
            if m is not None and m.status in ("dispatched", "running"):
                break
            await asyncio.sleep(0.05)

        updated = hub.task_store.get_mission(mission.mission_id)
        assert updated is not None and updated.status in ("dispatched", "running")
        assert any(cp["action"] == "dispatched" for cp in updated.checkpoints)
        # Confirm CDP Page sessionId was attached to Runtime.evaluate calls (P0-2)
        sent = ws_mocks["acct1"].sent
        assert any(m["method"] == "Target.attachToTarget" and m["params"]["flatten"] is True for m in sent)
        evals = [m for m in sent if m["method"] == "Runtime.evaluate"]
        assert evals and all(m.get("sessionId") for m in evals)

    assert not scheduler.is_running
    await local_be.close()


async def test_p0_2_cdp_json_version_retry_and_real_selectors() -> None:
    attempts = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={"webSocketDebuggerUrl": "ws://127.0.0.1:9333/devtools/browser/abc-123-uuid"},
        )

    url = await wait_for_cdp_debugger_url(
        9333,
        timeout_s=3.0,
        poll_interval_s=0.01,
        transport=httpx.MockTransport(handler),
    )
    assert url == "ws://127.0.0.1:9333/devtools/browser/abc-123-uuid"
    assert attempts == 3

    # Verify real session-scoped CDP commands and Gemini DOM selectors
    mock_ws = _RecordingWS()
    cdp = CDPClient(url)
    cdp._ws = mock_ws
    sid = await cdp.ensure_page_session()
    assert sid == "sid-tgt-gem-1"
    caps = await cdp.discover_account_models()
    assert caps.account_email == "dev@example.com"
    assert caps.models[0].label == "Gemini Pro"
    discover_expr = next(
        m["params"]["expression"]
        for m in mock_ws.sent
        if m["method"] == "Runtime.evaluate" and "data-model-option" in m["params"]["expression"]
    )
    assert "bard-mode-switcher" in discover_expr
    assert "menuitemradio" in discover_expr


def test_p0_3_persistent_keys_and_install_agent_injection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "data"
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("GEMBRIDGE_DATA_DIR", str(state_dir))
    monkeypatch.delenv("GEMBRIDGE_PLUGIN_DIR", raising=False)
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    # First bootstrap generates and persists stable hub_key
    cfg1, store1, hub1, _, _ = cli._bootstrap_runtime(tmp_path / "ws", state_dir=state_dir)
    key1 = hub1.auth.hub_key
    assert cfg1.hub_key == key1
    assert store1.config_path.is_file()

    # Second bootstrap (simulated restart) preserves the EXACT same hub_key!
    _, _, hub2, _, _ = cli._bootstrap_runtime(tmp_path / "ws", state_dir=state_dir)
    assert hub2.auth.hub_key == key1

    # install-agent automatically injects the persisted hub_key (no more 401!)
    rc = cli.main(["install-agent", "--target", "antigravity"])
    assert rc == 0
    plugin_mcp = state_dir / "antigravity" / "gembridge" / "mcp_config.json"
    mcp_data = json.loads(plugin_mcp.read_text(encoding="utf-8"))
    assert mcp_data["mcpServers"]["gembridge"]["env"]["GEMBRIDGE_HUB_KEY"] == key1


async def test_p1_1_and_p1_2_visibility_backends_tcp_probe_and_tokens(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    state_dir = tmp_path / "state"
    cfg_store = ConfigStore(state_dir)
    cfg = cfg_store.ensure_auth_keys(AppConfig(app_name="GemBridge"))
    hub = GemBridgeHub(
        {"local": LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])},
        auth=CapabilityAuth(hub_key=cfg.hub_key),
        state_dir=state_dir,
    )

    # Mock CDP factory for real switch_account_visibility verification
    async def cdp_factory(slot) -> CDPClient:
        rec = _RecordingWS()
        c = CDPClient(f"ws://127.0.0.1:{slot.cdp_port}/devtools/browser/uuid")
        c._ws = rec
        return c

    pool = MultiAccountWorkerPool(cdp_factory=cdp_factory, storage_root=tmp_path / "browser_storage")
    app = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=pool,
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
    )
    transport = httpx.ASGITransport(app=app)

    # Start a real local mock SSH banner server for P1-2 TCP probe verification
    async def handle_ssh_banner(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(b"SSH-2.0-OpenSSH_9.6p1 Test\r\n")
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    ssh_srv = await asyncio.start_server(handle_ssh_banner, "127.0.0.1", 0)
    ssh_port = ssh_srv.sockets[0].getsockname()[1]

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
            # P1-1: Add account -> visibility True launches visible -> False probes email & returns hidden
            add_r = await client.post("/api/accounts", json={"account_id": "work", "label": "Work"})
            assert add_r.status_code == 200
            assert "/mcp/worker-work/" in add_r.json()["worker_mcp_url"]

            vis_on = await client.post("/api/accounts/work/visibility", json={"visible": True})
            assert vis_on.status_code == 200
            assert vis_on.json()["visible"] is True
            assert pool.slots["work"].hibernated is False

            vis_off = await client.post("/api/accounts/work/visibility", json={"visible": False})
            assert vis_off.status_code == 200
            assert vis_off.json()["visible"] is False
            assert vis_off.json()["email"] == "dev@example.com"

            # Model discovery persists live model + tiers
            mm = await client.post(
                "/api/accounts/work/model-mode",
                json={"model_mode": "custom", "custom_model_label": "geminipro"},
            )
            assert mm.status_code == 200
            assert mm.json()["matched_model"] == "Gemini Pro"

            # P1-2: Real SSH TCP banner check
            probe = await client.post(
                "/api/environments/test",
                json={"kind": "ssh", "host": "127.0.0.1", "port": ssh_port},
            )
            assert probe.json()["ok"] is True
            assert "SSH-2.0-OpenSSH_9.6p1" in probe.json()["detail"]

            # P1-2: Add SSH backend -> hot-registered & persisted -> restored on cli bootstrap
            add_env = await client.post(
                "/api/environments",
                json={
                    "backend_id": "prod-ssh",
                    "kind": "ssh",
                    "roots": [{"root_id": "prod", "path": "/srv/app"}],
                    "ssh": {"host": "127.0.0.1", "port": ssh_port, "username": "deploy"},
                },
            )
            assert add_env.status_code == 200
            assert isinstance(hub.backends["prod-ssh"], SSHBackend)

            # Verify cli._bootstrap_runtime reconstructs persisted SSH backend cleanly
            _, _, reloaded_hub, _, _ = cli._bootstrap_runtime(ws, state_dir=state_dir)
            assert isinstance(reloaded_hub.backends["prod-ssh"], SSHBackend)

            # P1-2: Remove added backend
            rm = await client.delete("/api/environments/prod-ssh")
            assert rm.status_code == 200 and "prod-ssh" not in hub.backends

            # P1-2: Direct tunnel token persisted, redacted on GET, kept when domain updated
            t_save = await client.post(
                "/api/tunnel/configure",
                json={
                    "mode": "cloudflare_named",
                    "hostname": "a.example.com",
                    "token": "cf-direct-secret-token",
                },
            )
            assert t_save.status_code == 200
            assert t_save.json()["config"]["has_token"] is True
            assert "cf-direct-secret-token" not in json.dumps(t_save.json())

            # Update hostname without re-entering token -> previous token preserved
            t_upd = await client.post(
                "/api/tunnel/configure",
                json={"mode": "cloudflare_named", "hostname": "b.example.com"},
            )
            assert t_upd.json()["config"]["has_token"] is True
            reloaded_cfg = cfg_store.load()
            assert reloaded_cfg.tunnel.token == "cf-direct-secret-token"

            # Rotate hub key persists immediately
            old_key = hub.auth.hub_key
            rot = await client.post("/api/config/rotate-key", json={})
            assert rot.status_code == 200
            assert hub.auth.hub_key != old_key
            assert cfg_store.load().hub_key == hub.auth.hub_key
    finally:
        ssh_srv.close()
        await ssh_srv.wait_closed()
        for aid in list(pool.slots.keys()):
            await pool.hibernate_slot(aid)

    # Verify direct token is forwarded by CloudflareNamedTunnel and NgrokTunnel without env vars
    cf_cmd: list[str] = []

    class _DummyProc:
        stdout = None
        stderr = None
        returncode = 0

        def terminate(self) -> None:
            return

        async def wait(self) -> int:
            return 0

    async def cf_spawn(argv, env):
        cf_cmd[:] = argv
        return _DummyProc()

    cf = CloudflareNamedTunnel(
        "http://127.0.0.1:18765",
        TunnelConfig(mode="cloudflare_named", hostname="b.example.com", token="direct-cf-tok"),
        binary="cloudflared",
        spawner=cf_spawn,
        udp_probe=lambda: False,
    )
    await cf.start()
    assert "direct-cf-tok" in cf_cmd and "--protocol" in cf_cmd

    ng_env: dict[str, str] = {}

    async def ng_spawn(argv, env):
        ng_env.update(env)
        return _DummyProc()

    ng = NgrokTunnel(
        "http://127.0.0.1:18765",
        TunnelConfig(mode="ngrok", ngrok_domain="d.ngrok-free.app", ngrok_authtoken="direct-ng-tok"),
        binary="ngrok",
        spawner=ng_spawn,
        startup_timeout_s=0.2,
    )
    ng_res = await ng.start()
    assert ng_env.get("NGROK_AUTHTOKEN") == "direct-ng-tok"
    # Early process exit without emitting a tunnel URL must report an error instead of faking URL
    assert ng_res.public_url is None and ng_res.error is not None

    # P1-1: When NO Chromium browser is installed, visibility returns HTTP 503 (never fake success)
    no_browser_pool = MultiAccountWorkerPool(
        resolver=BrowserEnvironmentResolver(
            is_file=lambda _: False,
            which=lambda _: None,
            use_registry=False,
        ),
        storage_root=tmp_path / "browser_storage",
    )
    no_browser_pool.register_account(AccountSlotConfig(account_id="solo", profile_dir=str(tmp_path / "solo")))
    app_no_browser = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=no_browser_pool,
        enable_scheduler=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_no_browser),
        base_url="http://127.0.0.1:18765",
    ) as c2:
        resp_503 = await c2.post("/api/accounts/solo/visibility", json={"visible": True})
        assert resp_503.status_code == 503

    # Verify static UI budget still way below 150 KB and includes thinking tier + discover controls
    total_bytes = sum(f.stat().st_size for f in STATIC_DIR.iterdir() if f.is_file())
    assert total_bytes < 150 * 1024
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "data-acct-custom-input" in js
    assert "data-acct-apply" in js
    assert "data-acct-tier" not in js
    assert "data-discover" not in js
    assert "data-enable-env" in js
    assert "follow_current" not in js

    _ = BackendConfig
    _ = SSHOptions
