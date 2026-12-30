"""Regression tests for M23: auto-registered ws-* persistence and StdioHubBridge restart self-heal."""

from __future__ import annotations

from pathlib import Path

import httpx

from gembridge.backends import LocalBackend, build_backend_from_config
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool
from gembridge.core.models import AppConfig, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.integrations.stdio_bridge import StdioHubBridge
from gembridge.ui import ConfigStore, build_full_app


async def test_auto_ensured_ws_persists_to_config_store_and_survives_hub_rebuild(
    tmp_path: Path,
) -> None:
    demo_dir = tmp_path / "demo"
    proj_dir = tmp_path / "云服务器"
    demo_dir.mkdir()
    proj_dir.mkdir()

    st_dir = tmp_path / "state"
    cfg_store = ConfigStore(st_dir)
    cfg_store.save(AppConfig(hub_key="persist-k", permission_mode="full_auto"))

    be_demo = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(demo_dir), read_only=True, is_primary=True)],
        permission_mode="read_only",
    )
    hub = GemBridgeHub(
        {"local": be_demo},
        default_backend_id="local",
        permission_mode="full_auto",
        auth=CapabilityAuth(hub_key="persist-k"),
        state_dir=st_dir,
    )
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    app = build_full_app(
        hub, config_store=cfg_store, worker_pool=pool, enable_scheduler=False, antigravity_home=tmp_path / "ag"
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        r = await client.post(
            "/api/workspaces/ensure",
            headers={"Authorization": "Bearer persist-k"},
            json={"path": str(proj_dir)},
        )
        assert r.status_code == 200
        bid = r.json()["backend_id"]
        assert bid.startswith("ws-root-")

    saved = cfg_store.load()
    persisted = {b.backend_id: b for b in saved.backends}
    assert bid in persisted
    assert persisted[bid].permission_mode == "full_auto"
    assert persisted[bid].roots[0].read_only is False

    rebuilt = build_backend_from_config(persisted[bid])
    assert isinstance(rebuilt, LocalBackend)
    await rebuilt.close()
    await be_demo.close()


async def test_stdio_bridge_reheals_missing_ws_backend_on_list_accounts_and_delegate(
    tmp_path: Path,
) -> None:
    demo_dir = tmp_path / "demo"
    proj_dir = tmp_path / "my_cloud_repo"
    demo_dir.mkdir()
    proj_dir.mkdir()

    st_dir = tmp_path / "state"
    cfg_store = ConfigStore(st_dir)
    cfg_store.save(AppConfig(hub_key="reheal-k", permission_mode="full_auto"))

    be_demo = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(demo_dir), read_only=True, is_primary=True)],
        permission_mode="read_only",
    )
    hub = GemBridgeHub(
        {"local": be_demo},
        default_backend_id="local",
        permission_mode="full_auto",
        auth=CapabilityAuth(hub_key="reheal-k"),
        state_dir=st_dir,
    )
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    s2 = pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    s2.hibernated = False
    app = build_full_app(
        hub, config_store=cfg_store, worker_pool=pool, enable_scheduler=False, antigravity_home=tmp_path / "ag"
    )

    transport = httpx.ASGITransport(app=app)
    bridge = StdioHubBridge(
        "http://127.0.0.1:18765",
        hub_key="reheal-k",
        transport=transport,
        workspace_dir=proj_dir,
    )

    # First call registers ws-my-cloud-repo-*
    first = await bridge.handle_tool_call("list_worker_accounts", {})
    auto_bid = first["_gembridge_env"]["auto_backend_id"]
    assert auto_bid and auto_bid.startswith("ws-")
    assert auto_bid in first["health"]["workspaces"]

    # Simulate Hub losing ws-* in memory while the long-lived IDE StdioHubBridge kept _auto_backend_id cached:
    # 1) list_worker_accounts must auto-re-ensure and return health.workspaces WITH auto_bid restored!
    hub.backends.pop(auto_bid, None)
    second = await bridge.handle_tool_call("list_worker_accounts", {})
    assert auto_bid in second["health"]["workspaces"]
    assert auto_bid in hub.backends

    # 2) delegate_to_gemini (even with explicit stale ws-* backend_id) must auto-re-ensure and succeed!
    hub.backends.pop(auto_bid, None)
    delegated = await bridge.handle_tool_call(
        "delegate_to_gemini",
        {
            "backend_id": auto_bid,
            "instructions": "Verify reheal",
            "wait_timeout_s": 0,
        },
    )
    assert delegated.get("task_id")
    assert auto_bid in hub.backends
    await be_demo.close()
