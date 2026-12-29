"""Regression tests for M20: auto-registered workspaces must not inherit Demo read_only mode."""

from __future__ import annotations

from pathlib import Path

import httpx

from gembridge.backends import LocalBackend
from gembridge.core import WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.ui import ConfigStore, build_full_app


async def test_ensure_local_workspace_skips_readonly_demo_and_allows_writes(
    tmp_path: Path,
) -> None:
    demo_dir = tmp_path / "demo"
    demo_dir.mkdir()
    proj_dir = tmp_path / "psych_collection_system"
    proj_dir.mkdir()

    # Production topology: first backend "local" is the read-only Demo folder; global mode is full_auto.
    demo_be = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(demo_dir), read_only=True, is_primary=True)],
        permission_mode="read_only",
    )
    hub = GemBridgeHub(
        {"local": demo_be},
        default_backend_id="local",
        permission_mode="full_auto",
        auth=CapabilityAuth(hub_key="hub-k"),
        state_dir=tmp_path / "state",
    )

    info = hub.ensure_local_workspace(str(proj_dir))
    assert info["created"] is True
    ws_id = info["backend_id"]
    assert ws_id.startswith("ws-psych-collection-sys-")

    auto_be = hub.backends[ws_id]
    assert isinstance(auto_be, LocalBackend)
    assert auto_be.policy.mode == "full_auto"

    # Worker apply_changeset write must succeed inside auto-registered workspace
    res = await hub.dispatcher.call_tool(
        "apply_changeset",
        {
            "backend_id": ws_id,
            "note": "verify writable auto workspace",
            "operations": [{"op": "write", "path": "hello.txt", "content": "ok\n"}],
        },
    )
    assert res.get("applied") == 1 or (proj_dir / "hello.txt").read_text(encoding="utf-8") == "ok\n"
    assert (proj_dir / "hello.txt").read_text(encoding="utf-8") == "ok\n"
    # While Demo "local" stays strictly read_only
    assert demo_be.policy.mode == "read_only"

    await auto_be.close()
    await demo_be.close()


async def test_ensure_local_workspace_without_explicit_hub_mode_still_skips_readonly_root(
    tmp_path: Path,
) -> None:
    demo_dir = tmp_path / "demo"
    demo_dir.mkdir()
    other_ws = tmp_path / "qqbot"
    other_ws.mkdir()
    auto_dir = tmp_path / "new_repo"
    auto_dir.mkdir()

    demo_be = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(demo_dir), read_only=True, is_primary=True)],
        permission_mode="read_only",
    )
    qqbot_be = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(other_ws), read_only=False, is_primary=True)],
        permission_mode="workspace_only",
    )
    hub = GemBridgeHub(
        {"local": demo_be, "qqbot": qqbot_be},
        auth=CapabilityAuth(hub_key="k"),
        state_dir=tmp_path / "st",
    )

    info = hub.ensure_local_workspace(str(auto_dir))
    auto_be = hub.backends[info["backend_id"]]
    assert isinstance(auto_be, LocalBackend)
    assert auto_be.policy.mode == "workspace_only"

    # UI /api/config/permission updates hub.permission_mode while keeping read-only Demo locked
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "st"),
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        r = await client.post("/api/config/permission", json={"mode": "full_auto"})
        assert r.status_code == 200
        assert hub.permission_mode == "full_auto"
        assert auto_be.policy.mode == "full_auto"
        assert demo_be.policy.mode == "read_only"

    await auto_be.close()
    await qqbot_be.close()
    await demo_be.close()
