"""Regression tests for M21: live UI WS accounts sync, quota reset recovery, and expired chat GC."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from gembridge.backends import LocalBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool
from gembridge.browser.usage import UsageSnapshot
from gembridge.browser.usage_ops import (
    USAGE_REFRESH_INTERVAL_S,
    slot_is_quota_exhausted,
    slot_is_usable,
    slot_quota_block_reason,
)
from gembridge.core import AccountSlotConfig, WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub
from gembridge.ui import ConfigStore, build_full_app


def test_transient_usage_timeout_preserves_reserve_usability_while_fresh(
    tmp_path: Path,
) -> None:
    now_ts = time.time()
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browsers")
    slot = pool.register_account(
        AccountSlotConfig(
            account_id="account-2",
            current_reserve_percent=10,
            weekly_reserve_percent=10,
        )
    )
    # Simulate a transient scrape timeout that preserved recent valid 3% / 20% cached figures
    slot.usage = UsageSnapshot(
        current_usage="已使用 3% 重置时间：22:41",
        weekly_limit="已使用 20% 重置时间：12月30日21:41",
        fetched_at=now_ts - 600.0,
        ok=False,
        error="usage refresh timed out after 35s",
    )
    assert slot_quota_block_reason(slot, now_ts=now_ts) is None
    assert slot_is_usable(slot, now_ts=now_ts) is True

    # Login required must still block immediately even if cached numbers existed
    slot.usage = UsageSnapshot(
        current_usage="已使用 3%",
        weekly_limit="已使用 20%",
        fetched_at=now_ts - 60.0,
        ok=False,
        error="login required",
    )
    assert "unavailable" in (slot_quota_block_reason(slot, now_ts=now_ts) or "")
    assert slot_is_usable(slot, now_ts=now_ts) is False


async def test_hibernated_exhausted_account_wakes_and_recovers_after_quota_reset(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    class _ResettingCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9323/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-u4"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 12.0
        ) -> bool:
            _ = (session_id, timeout_s)
            return True

        async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
            _ = session_id
            return "ganjumailuo@gmail.com"

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            _ = session_id
            return False

        async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
            _ = session_id
            return {
                "ok": True,
                "text": "Current usage\n0% used Resets at 11:29 PM\nWeekly limit\n10% used Resets Jan 4",
            }

        async def send(
            self,
            method: str,
            params: dict[str, Any] | None = None,
            *,
            session_id: str | None = None,
            timeout_s: float | None = 30.0,
        ) -> dict[str, Any]:
            _ = (method, params, session_id, timeout_s)
            return {}

        async def graceful_close(self) -> None:
            return None

    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: _async_val(_ResettingCDP()),
        storage_root=tmp_path / "browsers",
    )
    s4 = pool.register_account(
        AccountSlotConfig(account_id="account-4", reserve_percent=0, profile_dir=str(tmp_path / "p4"))
    )
    # Account-4 hit 100% earlier (>15 min ago) and hibernated with reserve_percent == 0
    s4.hibernated = True
    s4.usage = UsageSnapshot(
        current_usage="100% used Resets at 6:29 PM",
        weekly_limit="10% used Resets Jan 4",
        fetched_at=time.time() - USAGE_REFRESH_INTERVAL_S - 60.0,
        ok=True,
    )
    assert slot_is_quota_exhausted(s4) is True
    assert slot_is_usable(s4) is False

    sched = BackgroundMissionScheduler(hub, pool, chat_gc_interval_s=0.0)
    await sched.run_once()

    # Scheduler must wake hibernated exhausted account, detect 0% reset, and unblock it!
    assert slot_is_quota_exhausted(s4) is False
    assert slot_is_usable(s4) is True
    assert "0% used" in (s4.usage.current_usage or "")

    await be.close()


async def test_scheduler_auto_sweeps_whitelisted_expired_chats_newest_first(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    deleted_order: list[str] = []

    class _GcCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9323/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-gc"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def delete_conversation(
            self,
            chat_id: str,
            *,
            session_id: str | None = None,
            timeout_s: float = 2.8,
        ) -> dict[str, Any]:
            _ = (session_id, timeout_s)
            deleted_order.append(chat_id)
            return {"deleted": True, "status": "deleted", "chat_id": chat_id}

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def graceful_close(self) -> None:
            return None

    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: _async_val(_GcCDP()),
        storage_root=tmp_path / "browsers",
    )
    pool.register_account(
        AccountSlotConfig(account_id="account-4", profile_dir=str(tmp_path / "p4"))
    )

    # Record 3 completed task chats + 1 still-running task chat
    for idx, cid in enumerate(("aaaa1111bbbb2222", "cccc3333dddd4444", "eeee5555ffff6666")):
        rec = hub.task_store.create_mission(instructions=f"done-{idx}", backend_id="local")
        hub.task_store.record_task_chat("account-4", rec.task_id, cid)
        hub.task_store.complete_task(rec.task_id, status="completed", summary="ok")

    live_rec = hub.task_store.create_mission(instructions="still-running", backend_id="local")
    hub.task_store.mark_dispatched(live_rec.task_id, account_id="account-2", status="running")
    hub.task_store.record_task_chat("account-4", live_rec.task_id, "99990000aaaabbbb")

    sched = BackgroundMissionScheduler(
        hub, pool, chat_gc_interval_s=0.05, chat_gc_batch_size=2
    )
    out1 = await sched.run_once()
    assert out1["swept_chats"] == {"account-4": 2}
    # Must sweep newest-first (eeee... then cccc...) and never touch in-flight 9999...
    assert deleted_order == ["eeee5555ffff6666", "cccc3333dddd4444"]
    assert hub.task_store.list_recorded_chats("account-4") == ["aaaa1111bbbb2222"]

    await _sleep_short()
    out2 = await sched.run_once()
    assert out2["swept_chats"] == {"account-4": 1}
    assert hub.task_store.list_recorded_chats("account-4") == []
    assert "99990000aaaabbbb" not in deleted_order

    await be.close()


def test_ws_events_pushes_live_accounts_and_delete_js_scopes_single_row(
    tmp_path: Path,
) -> None:
    captured_js: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured_js.append(str((params or {}).get("expression") or ""))
            return {"result": {"value": {"deleted": True, "status": "deleted", "chat_id": "a7adb8b8aa7ebb14"}}}
        return {}

    import asyncio

    cdp = CDPClient("ws://127.0.0.1:9323/ws", command_handler=handler)
    asyncio.run(cdp.delete_conversation("a7adb8b8aa7ebb14"))
    assert captured_js
    js = captured_js[-1]
    assert "conversation actions" in js
    assert "findScopedRow" in js
    assert "side-nav-sparkle-button" in js

    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browsers")
    pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "st"),
        worker_pool=pool,
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    with (
        TestClient(app, base_url="http://127.0.0.1:18765", client=("127.0.0.1", 50000)) as client,
        client.websocket_connect(
            "ws://127.0.0.1:18765/ws/events", headers={"origin": "http://127.0.0.1:18765"}
        ) as ws,
    ):
        msg = ws.receive_json()
        assert msg["type"] == "overview"
        assert isinstance(msg.get("accounts"), list)
        assert msg["accounts"][0]["account_id"] == "account-2"
        app.state.shutting_down = True
        if getattr(app.state, "shutdown_event", None) is not None:
            app.state.shutdown_event.set()


async def _async_val(val: Any) -> Any:
    return val


async def _sleep_short() -> None:
    import asyncio

    await asyncio.sleep(0.06)
