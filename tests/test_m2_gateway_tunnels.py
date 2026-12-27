"""Tests for M2: multiplexed MCP gateway, ToolAnnotations, OAuth 2.1, and tunnels."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from gembridge.backends import LocalBackend, PeerBackend
from gembridge.core import (
    RECEIPT_MAX_BYTES,
    PeerOptions,
    TunnelConfig,
    WorkspaceRoot,
    sha256_bytes,
)
from gembridge.gateway import (
    READ_ONLY_TOOL_NAMES,
    CapabilityAuth,
    FlightRecorder,
    GemBridgeHub,
    TaskRuntimeStore,
    create_app,
    validate_read_only_annotations,
)
from gembridge.tunnels import (
    CloudflareNamedTunnel,
    CloudflareQuickTunnel,
    NgrokTunnel,
    TunnelManager,
    get_tunnel_wizard_guides,
    parse_ngrok_public_url,
    parse_trycloudflare_url,
    probe_loopback_health,
    strip_proxy_env,
)


def _rpc(method: str, params: dict | None = None, req_id: int = 1) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


class _FakeStream:
    def __init__(self, lines: list[bytes]) -> None:
        self._lines = list(lines)

    async def readline(self) -> bytes:
        await asyncio.sleep(0)
        if not self._lines:
            return b""
        return self._lines.pop(0)


class _FakeProc:
    def __init__(self, stdout_lines: list[bytes] = (), stderr_lines: list[bytes] = ()) -> None:
        self.stdout = _FakeStream(list(stdout_lines))
        self.stderr = _FakeStream(list(stderr_lines))
        self.returncode: int | None = None
        self.terminated = False

    def terminate(self) -> None:
        self.terminated = True
        self.returncode = 0

    def kill(self) -> None:
        self.terminated = True
        self.returncode = -9

    async def wait(self) -> int:
        return self.returncode or 0


def test_tool_annotations_completeness() -> None:
    assert validate_read_only_annotations() is True
    assert len(READ_ONLY_TOOL_NAMES) == 11


async def test_multiplexed_hub_worker_and_auth(tmp_path: Path) -> None:
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / "hello.py").write_bytes(b"x = 1\n")

    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="hub-secret-key", worker_keys={"slot1": "worker-1-key"}, pairing_code="123456")
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")
    app = create_app(hub)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        # Health check
        hr = await client.get("/health")
        assert hr.status_code == 200
        assert hr.json()["status"] == "ok"

        # Invalid keys rejected
        assert (await client.post("/mcp/hub/wrong-key", json=_rpc("ping"))).status_code == 401
        assert (await client.post("/mcp/worker-slot1/wrong", json=_rpc("ping"))).status_code == 401

        # Initialize hub endpoint returns Mcp-Session-Id
        init_r = await client.post("/mcp/hub/hub-secret-key", json=_rpc("initialize"))
        assert init_r.status_code == 200
        assert "mcp-session-id" in init_r.headers

        # ?token= compatibility works
        ping_r = await client.post("/mcp/hub?token=hub-secret-key", json=_rpc("ping"))
        assert ping_r.status_code == 200 and ping_r.json()["result"] == {}

        # Read-only annotations exposed on tools/list
        tools_r = await client.post("/mcp/hub/hub-secret-key", json=_rpc("tools/list"))
        hub_tools = {t["name"]: t for t in tools_r.json()["result"]["tools"]}
        assert "dispatch_autonomous_mission" in hub_tools
        for ro_name in READ_ONLY_TOOL_NAMES:
            ann = hub_tools[ro_name]["annotations"]
            assert ann["readOnlyHint"] is True
            assert ann["destructiveHint"] is False
        assert hub_tools["get_pending_task"]["annotations"]["readOnlyHint"] is False
        assert hub_tools["get_pending_task"]["annotations"]["readOnlyHint"] is False

        # Worker endpoint hides & rejects hub-only dispatch_autonomous_mission
        w_tools_r = await client.post("/mcp/worker-slot1/worker-1-key", json=_rpc("tools/list"))
        worker_tools = {t["name"] for t in w_tools_r.json()["result"]["tools"]}
        assert "dispatch_autonomous_mission" not in worker_tools
        denied = await client.post(
            "/mcp/worker-slot1/worker-1-key",
            json=_rpc("tools/call", {"name": "dispatch_autonomous_mission", "arguments": {"instructions": "x"}}),
        )
        assert "error" in denied.json()

        # Dispatch autonomous mission from hub -> persists to disk
        m_resp = await client.post(
            "/mcp/hub/hub-secret-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "dispatch_autonomous_mission",
                    "arguments": {
                        "title": "Refactor module",
                        "instructions": "Update hello.py to x = 2",
                        "max_turns": 8,
                    },
                },
            ),
        )
        m_data = m_resp.json()["result"]["structuredContent"]
        assert m_data["status"] == "queued"

        # Reload store from disk to prove persistence
        reloaded = TaskRuntimeStore(state_dir=tmp_path / "state")
        persisted = reloaded.get_mission(m_data["mission_id"])
        assert persisted is not None and persisted.instructions == "Update hello.py to x = 2"

        # Worker claims pending task via get_pending_task
        claim_r = await client.post(
            "/mcp/worker-slot1/worker-1-key",
            json=_rpc("tools/call", {"name": "get_pending_task", "arguments": {}}),
        )
        claimed = claim_r.json()["result"]["structuredContent"]
        assert claimed["has_task"] is True
        task_id = claimed["task"]["task_id"]

        # Apply atomic changeset with optimistic lock + verify_command
        old_sha = sha256_bytes(b"x = 1\n")
        cs_r = await client.post(
            "/mcp/worker-slot1/worker-1-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "apply_changeset",
                    "arguments": {
                        "task_id": task_id,
                        "note": "bump x to 2",
                        "operations": [
                            {
                                "op": "patch",
                                "path": "hello.py",
                                "patch": "<<<<<<< SEARCH\nx = 1\n=======\nx = 2\n>>>>>>> REPLACE\n",
                                "expected_sha256": old_sha,
                            },
                            {
                                "op": "write",
                                "path": "created.txt",
                                "content": "ok\n",
                                "expected_sha256": "absent",
                            },
                        ],
                        "verify_command": f'"{sys.executable}" -c "import hello; assert hello.x == 2; print(\'verified\')"',
                    },
                },
            ),
        )
        cs_sc = cs_r.json()["result"]["structuredContent"]
        assert cs_sc["verify"]["exit_code"] == 0
        assert "verified" in cs_sc["verify"]["stdout"]
        snap_id = cs_sc["snapshot_id"]

        # Optimistic SHA lock conflict aborts BEFORE modifying any file
        bad_cs = await client.post(
            "/mcp/worker-slot1/worker-1-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "apply_changeset",
                    "arguments": {
                        "operations": [
                            {"op": "write", "path": "untouched.txt", "content": "should not exist"},
                            {"op": "write", "path": "hello.py", "content": "broken", "expected_sha256": "0" * 64},
                        ]
                    },
                },
            ),
        )
        assert bad_cs.json()["result"]["isError"] is True
        assert not (ws / "untouched.txt").exists()
        assert (ws / "hello.py").read_text(encoding="utf-8") == "x = 2\n"

        # Report task done -> verified <= 3 KB Ground-Truth Receipt
        done_r = await client.post(
            "/mcp/worker-slot1/worker-1-key",
            json=_rpc(
                "tools/call",
                {"name": "report_task_done", "arguments": {"task_id": task_id, "summary": "All green"}},
            ),
        )
        receipt = done_r.json()["result"]["structuredContent"]
        assert receipt["status"] == "completed"
        assert len(json.dumps(receipt, ensure_ascii=True, separators=(",", ":")).encode("utf-8")) <= RECEIPT_MAX_BYTES
        assert any(f["path"] == "hello.py" and f["action"] == "modified" for f in receipt["files_changed"])

        # Rollback changeset restores hello.py and deletes created.txt
        rb_r = await client.post(
            "/mcp/hub/hub-secret-key",
            json=_rpc("tools/call", {"name": "rollback_changeset", "arguments": {"snapshot_id": snap_id}}),
        )
        assert rb_r.json()["result"]["isError"] is False
        assert (ws / "hello.py").read_text(encoding="utf-8") == "x = 1\n"
        assert not (ws / "created.txt").exists()

        # Peer RPC integration using PeerBackend against this Hub
        peer = PeerBackend(
            PeerOptions(hub_url="http://127.0.0.1:18765", pairing_code="123456"),
            transport=transport,
        )
        pr = await peer.read_file("hello.py")
        assert pr.content == "x = 1\n"
        await peer.close()

    await be.close()


async def test_oauth21_dcr_pkce_flow(tmp_path: Path) -> None:
    be = LocalBackend([WorkspaceRoot(root_id="r", path=str(tmp_path), is_primary=True)])
    auth = CapabilityAuth(hub_key="hub-k", auto_approve_oauth=True)
    app = create_app(GemBridgeHub({"local": be}, auth=auth))
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="https://bridge.example.com") as client:
        pr_meta = await client.get("/.well-known/oauth-protected-resource")
        as_meta = await client.get("/.well-known/oauth-authorization-server")
        assert pr_meta.status_code == 200
        assert as_meta.status_code == 200
        assert as_meta.json()["registration_endpoint"] == "https://bridge.example.com/register"

        reg = await client.post(
            "/register",
            json={"client_name": "Gemini Web", "redirect_uris": ["https://gemini.google.com/callback"]},
        )
        assert reg.status_code == 201
        cid = reg.json()["client_id"]

        verifier = "my-super-secret-pkce-verifier-string"
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")

        auth_r = await client.get(
            "/authorize",
            params={
                "client_id": cid,
                "redirect_uri": "https://gemini.google.com/callback",
                "state": "xyz",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        assert auth_r.status_code == 302
        qs = parse_qs(urlparse(auth_r.headers["location"]).query)
        assert qs["state"] == ["xyz"]
        code = qs["code"][0]

        tok_bad = await client.post(
            "/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "client_id": cid,
                "redirect_uri": "https://gemini.google.com/callback",
                "code_verifier": "wrong-verifier",
            },
        )
        assert tok_bad.status_code == 400

        # Re-issue and exchange with valid verifier
        auth_r2 = await client.get(
            "/authorize",
            params={
                "client_id": cid,
                "redirect_uri": "https://gemini.google.com/callback",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        code2 = parse_qs(urlparse(auth_r2.headers["location"]).query)["code"][0]
        tok_r = await client.post(
            "/token",
            data={
                "grant_type": "authorization_code",
                "code": code2,
                "client_id": cid,
                "redirect_uri": "https://gemini.google.com/callback",
                "code_verifier": verifier,
            },
        )
        assert tok_r.status_code == 200
        access = tok_r.json()["access_token"]

        # Access MCP hub using issued Bearer token
        mcp_r = await client.post(
            "/mcp/hub",
            headers={"Authorization": f"Bearer {access}"},
            json=_rpc("ping"),
        )
        assert mcp_r.status_code == 200
    await be.close()


def test_flight_recorder_rotation_and_redaction(tmp_path: Path) -> None:
    log = tmp_path / "flight.jsonl"
    rec = FlightRecorder(log, max_bytes=1024, backup_count=2)
    for i in range(12):
        rec.record("tools/call", {"i": i, "token": "sk-proj-1234567890abcdefghijkl", "pad": "x" * 120})
    assert log.is_file()
    assert (tmp_path / "flight.jsonl.1").is_file()
    content = log.read_text(encoding="utf-8") + (tmp_path / "flight.jsonl.1").read_text(encoding="utf-8")
    assert "sk-proj-1234567890" not in content


async def test_tunnels_url_parse_http2_fallback_and_proxy_strip(monkeypatch: pytest.MonkeyPatch) -> None:
    # Proxy stripping
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("https_proxy", "http://127.0.0.1:7890")
    monkeypatch.setenv("ALL_PROXY", "socks5://127.0.0.1:7891")
    monkeypatch.setenv("NO_PROXY", "localhost")
    cleaned = strip_proxy_env()
    for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        assert key not in {k.upper() for k in cleaned}

    # URL parsers
    assert (
        parse_trycloudflare_url("INF | + https://bright-cat-42.trycloudflare.com |")
        == "https://bright-cat-42.trycloudflare.com"
    )
    assert (
        parse_ngrok_public_url('{"lvl":"info","url":"https://my-app.ngrok-free.app"}')
        == "https://my-app.ngrok-free.app"
    )
    # Must NEVER match dashboard.ngrok.com links inside ngrok error JSON lines
    assert (
        parse_ngrok_public_url(
            '{"lvl":"eror","msg":"failed","err":"Sign up: https://dashboard.ngrok.com/signup ERR_NGROK_4018"}'
        )
        is None
    )

    # CloudflareQuickTunnel parses URL
    async def quick_spawn(argv, env):
        return _FakeProc(stderr_lines=[b"INF | https://demo-box-99.trycloudflare.com |\n"])

    qt = CloudflareQuickTunnel("http://127.0.0.1:18765", binary="cloudflared", spawner=quick_spawn)
    q_status = await qt.start()
    assert q_status.running and q_status.public_url == "https://demo-box-99.trycloudflare.com"
    await qt.stop()

    # CloudflareNamedTunnel auto falls back to --protocol http2 when UDP probe returns False
    captured_cmd: list[str] = []

    async def named_spawn(argv, env):
        captured_cmd[:] = argv
        return _FakeProc()

    nt = CloudflareNamedTunnel(
        "http://127.0.0.1:18765",
        TunnelConfig(mode="cloudflare_named", hostname="mcp.example.com", token="tok-m2"),
        binary="cloudflared",
        spawner=named_spawn,
        udp_probe=lambda: False,
    )
    n_status = await nt.start()
    assert "--protocol" in captured_cmd and "http2" in captured_cmd
    assert n_status.protocol == "http2"
    assert n_status.public_url == "https://mcp.example.com"
    await nt.stop()

    # NgrokTunnel strips proxy vars from child env
    captured_env: dict[str, str] = {}

    async def ngrok_spawn(argv, env):
        captured_env.update(env)
        return _FakeProc(stdout_lines=[b'{"msg":"started tunnel","url":"https://static.ngrok-free.app"}\n'])

    ng = NgrokTunnel(
        "http://127.0.0.1:18765",
        TunnelConfig(mode="ngrok", ngrok_domain="static.ngrok-free.app"),
        binary="ngrok",
        spawner=ngrok_spawn,
    )
    ng_status = await ng.start()
    assert ng_status.public_url == "https://static.ngrok-free.app"
    assert "HTTP_PROXY" not in {k.upper() for k in captured_env}
    assert "ALL_PROXY" not in {k.upper() for k in captured_env}
    await ng.stop()

    # Wizard guides cover all 3 modes
    guides = get_tunnel_wizard_guides()
    assert set(guides.keys()) == {"cloudflare_quick", "cloudflare_named", "ngrok"}

    # TunnelManager + loopback health probe
    mgr = TunnelManager("http://127.0.0.1:18765", spawner=quick_spawn)
    st = await mgr.start(TunnelConfig(mode="cloudflare_quick"), binary="cloudflared")
    assert st.running
    await mgr.stop()
    ok = await probe_loopback_health(
        "http://127.0.0.1:18765/health",
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"status": "ok"})),
    )
    assert ok is True
