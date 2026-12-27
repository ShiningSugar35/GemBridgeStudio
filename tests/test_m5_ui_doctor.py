"""Tests for M5: zero-Node UI bundle budget, console REST API, Doctor, tray, and launchers."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from gembridge.backends import LocalBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool
from gembridge.core import AppConfig, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.tunnels import TunnelManager
from gembridge.ui import STATIC_DIR, ConfigStore, build_full_app, create_tray_icon_image


def test_static_bundle_under_150kb_and_zero_node() -> None:
    files = list(STATIC_DIR.iterdir())
    names = {f.name for f in files}
    assert {"index.html", "app.js", "styles.css"}.issubset(names)
    total_bytes = sum(f.stat().st_size for f in files if f.is_file())
    assert total_bytes < 150 * 1024, f"Static UI exceeded 150 KB: {total_bytes} bytes"
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    assert 'type="module"' in html
    assert "http://" not in html and "https://" not in html  # zero external CDN deps
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "follow_current" not in js


def test_launcher_encoding_rules() -> None:
    root = Path(__file__).resolve().parent.parent
    exe_path = root / "GemBridge.exe"
    assert exe_path.is_file()
    raw_exe = exe_path.read_bytes()
    assert raw_exe.startswith(b"MZ"), "GemBridge.exe must be a valid Windows PE executable"
    assert len(raw_exe) < 1024 * 1024, "GemBridge.exe should remain lightweight (< 1 MB)"
    assert not (root / "启动 GemBridge.bat").exists()
    assert not (root / "重启 GemBridge.bat").exists()

    for rel in ("scripts/install-gembridge.ps1", "scripts/build-exe.ps1"):
        ps1_path = root / rel
        assert ps1_path.is_file(), rel
        raw_ps1 = ps1_path.read_bytes()
        assert raw_ps1.startswith(b"\xef\xbb\xbf"), f"{rel} must be UTF-8 with BOM"


def test_tray_icon_generation() -> None:
    img = create_tray_icon_image(64)
    assert img.size == (64, 64)


async def test_console_api_doctor_snapshots_and_tunnel_switch(tmp_path: Path) -> None:
    ws = tmp_path / "proj"
    ws.mkdir()
    (ws / "note.txt").write_bytes(b"v1\n")

    be = LocalBackend([WorkspaceRoot(root_id="proj", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="ui-test-key")
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")
    cfg_store = ConfigStore(tmp_path / "state")
    cfg_store.save(AppConfig(app_name="GemBridge"))

    async def _fake_cdp_handler(method: str, params: dict | None) -> dict:
        if method == "Target.getTargets":
            return {
                "targetInfos": [
                    {"targetId": "t1", "type": "page", "url": "https://gemini.google.com/app"}
                ]
            }
        if method == "Target.attachToTarget":
            return {"sessionId": "sid-t1"}
        if method == "Runtime.evaluate":
            expr = str((params or {}).get("expression") or "")
            if "data-model-option" in expr and "models" in expr:
                return {
                    "result": {
                        "value": {
                            "models": [{"label": "Gemini Pro"}, {"label": "Helium"}],
                            "account_email": "work@example.com",
                        }
                    }
                }
            return {"result": {"value": True}}
        return {}

    async def _cdp_factory(_slot) -> CDPClient:
        return CDPClient("ws://127.0.0.1:9320/devtools/browser", command_handler=_fake_cdp_handler)

    pool = MultiAccountWorkerPool(cdp_factory=_cdp_factory, storage_root=tmp_path / "browser_storage")
    t_mgr = TunnelManager("http://127.0.0.1:18765")
    fake_home = tmp_path / "ag_home"

    app = build_full_app(
        hub,
        config_store=cfg_store,
        tunnel_manager=t_mgr,
        worker_pool=pool,
        antigravity_home=fake_home,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        # Static console served
        idx = await client.get("/")
        assert idx.status_code == 200 and "GemBridge Studio" in idx.text
        js_resp = await client.get("/static/app.js")
        assert js_resp.status_code == 200

        # Overview
        ov = (await client.get("/api/overview")).json()
        assert ov["app_name"] == "GemBridge"
        assert "@GemBridge" in ov["starter_prompt"]
        assert "ui-test-key" in ov["hub_url"]

        # Environments discovery
        env_resp = await client.get("/api/environments")
        assert env_resp.status_code == 200
        assert "registered" in env_resp.json()

        # Enqueue an active mission, then switch tunnel mode -> mission preserved!
        mission = hub.task_store.create_mission(instructions="Keep running", backend_id="local")
        t_cfg = await client.post(
            "/api/tunnel/configure",
            json={"mode": "cloudflare_named", "hostname": "mcp.example.com", "prefer_http2": True},
        )
        assert t_cfg.status_code == 200
        assert t_cfg.json()["active_missions_preserved"] == 1
        assert hub.task_store.get_mission(mission.mission_id) is not None

        # Invalid tunnel mode rejected by Pydantic
        bad_t = await client.post("/api/tunnel/configure", json={"mode": "bogus"})
        assert bad_t.status_code == 422

        # Add account slot & reject invalid follow_current model_mode
        acc_r = await client.post("/api/accounts", json={"account_id": "work", "label": "Work"})
        assert acc_r.status_code == 200
        bad_mm = await client.post("/api/accounts/work/model-mode", json={"model_mode": "follow_current"})
        assert bad_mm.status_code == 422
        good_mm = await client.post(
            "/api/accounts/work/model-mode",
            json={"model_mode": "custom", "custom_model_label": "GeminiPro"},
        )
        assert good_mm.status_code == 200
        assert good_mm.json()["matched_model"] == "Gemini Pro"

        # Apply changeset via hub tool, list snapshots via UI API, then rollback via UI API
        cs_out = await hub.dispatcher.call_tool(
            "apply_changeset",
            {"operations": [{"op": "write", "path": "note.txt", "content": "v2\n"}], "note": "edit note"},
        )
        snap_id = cs_out["snapshot_id"]
        snaps = (await client.get("/api/snapshots")).json()["snapshots"]
        assert any(s["snapshot_id"] == snap_id for s in snaps)
        rb = await client.post(f"/api/snapshots/{snap_id}/rollback")
        assert rb.status_code == 200
        assert (ws / "note.txt").read_bytes() == b"v1\n"

        # 10-item Doctor + one-click fix installs Antigravity plugin
        doc = (await client.get("/api/doctor")).json()
        assert doc["count"] == 10
        fix_r = await client.post("/api/doctor/fix/install_plugin")
        assert fix_r.status_code == 200 and fix_r.json()["ok"] is True
        int_status = (await client.get("/api/integrations/status")).json()
        assert int_status["antigravity_plugin_installed"] is True

        # Permission mode toggle
        p_resp = await client.post("/api/config/permission", json={"mode": "read_only"})
        assert p_resp.status_code == 200 and p_resp.json()["permission_mode"] == "read_only"
        with pytest.raises(PermissionError):
            await be.write_file("blocked.txt", "no")

    await be.close()
