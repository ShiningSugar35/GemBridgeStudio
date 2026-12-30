"""Regression tests for M24: visible-sidebar chat deletion, busy-account GC, and false-deleted reconciliation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from gembridge.backends import LocalBackend
from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool, TabSession
from gembridge.core.models import WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub


def test_delete_conversation_js_never_clicks_new_chat_and_guards_unloaded_sidebar() -> None:
    captured_js: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured_js.append(str((params or {}).get("expression") or ""))
            return {
                "result": {
                    "value": {
                        "deleted": True,
                        "status": "deleted",
                        "chat_id": "538cda6cf3a15444",
                    }
                }
            }
        return {}

    import asyncio

    cdp = CDPClient("ws://127.0.0.1:9321/ws", command_handler=handler)
    res = asyncio.run(cdp.delete_conversation("538cda6cf3a15444"))
    assert res["deleted"] is True
    js = captured_js[-1]
    assert "visibleSidebarLinks" in js
    assert "发起新对话" in js
    assert "sidebar_not_loaded" in js
    assert "not_in_loaded_window" in js
    assert "findScopedRow" in js
    assert "side-nav-sparkle-button" in js


async def test_reconcile_recovers_falsely_deleted_and_orphan_gembridge_chats_never_personal(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    # 1) Done task whose chat_id was falsely marked deleted earlier by collapsed-sidebar not_found
    done_m = hub.task_store.create_mission(instructions="finished", backend_id="local")
    hub.task_store.record_task_chat("account-2", done_m.task_id, "538cda6cf3a15444")
    hub.task_store.complete_task(done_m.task_id, status="completed", summary="ok")
    hub.task_store.mark_chat_deleted("account-2", "538cda6cf3a15444")
    assert hub.task_store.list_recorded_chats("account-2") == []

    # 2) Currently running task whose chat_id must NEVER be recovered for deletion
    live_m = hub.task_store.create_mission(instructions="running", backend_id="local")
    hub.task_store.mark_dispatched(live_m.task_id, account_id="account-2", status="running")
    hub.task_store.record_task_chat("account-2", live_m.task_id, "9e5217be4aac1414")

    # 3) Completed task whose sidebar item was never recorded in task_chat_history.json
    orphan_m = hub.task_store.create_mission(instructions="orphan", backend_id="local")
    hub.task_store.complete_task(orphan_m.task_id, status="completed", summary="ok")

    sidebar_items = [
        {"chat_id": "538cda6cf3a15444", "label": "领取 R8 任务"},
        {"chat_id": "9e5217be4aac1414", "label": f"@GemBridge 领取任务 #{live_m.task_id}"},
        {
            "chat_id": "3fd76cd82b4ecde7",
            "label": f"“@GemBridge  领取任务 #{orphan_m.task_id} 并调用 get_pending_task”的更多选项",
        },
        {"chat_id": "cf21ae2c761c0eca", "label": "课程整合报告撰写与润色"},
        {"chat_id": "eb76e4de28c6abe6", "label": "脑计划进展文档优化"},
    ]
    recovered = hub.task_store.reconcile_sidebar_task_chats(
        "account-2", sidebar_items, active_chat_ids={"9e5217be4aac1414"}
    )
    assert set(recovered) == {"538cda6cf3a15444", "3fd76cd82b4ecde7"}
    pending = hub.task_store.list_recorded_chats("account-2")
    assert set(pending) == {"538cda6cf3a15444", "3fd76cd82b4ecde7"}
    # Personal chats MUST NEVER appear in recorded/pending whitelist
    assert "cf21ae2c761c0eca" not in pending
    assert "eb76e4de28c6abe6" not in pending
    await be.close()


async def test_busy_account_sweeps_finished_chats_without_touching_active_tab_and_ignores_sidebar_unloaded(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    deleted_calls: list[str] = []
    unloaded_once = {"done": False}

    class _BusyGcCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9322/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-busy"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def scan_sidebar_conversations(
            self, *, session_id: str | None = None
        ) -> list[dict[str, str]]:
            _ = session_id
            return [
                {"chat_id": "1111222233334444", "label": "old falsely deleted task"},
                {"chat_id": "aaaa9999bbbb8888", "label": "Personal research notes"},
            ]

        async def delete_conversation(
            self,
            chat_id: str,
            *,
            session_id: str | None = None,
            timeout_s: float = 2.8,
        ) -> dict[str, Any]:
            _ = (session_id, timeout_s)
            deleted_calls.append(chat_id)
            if chat_id == "5555666677778888" and not unloaded_once["done"]:
                unloaded_once["done"] = True
                return {"deleted": False, "status": "sidebar_not_loaded", "chat_id": chat_id}
            return {"deleted": True, "status": "deleted", "chat_id": chat_id}

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

    cdp_inst = _BusyGcCDP()

    async def _factory(_slot: Any) -> CDPClient:
        return cdp_inst

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        unlock_single_project_session_limit=True,
        max_concurrent_tabs_per_account=5,
        storage_root=tmp_path / "browsers",
    )
    s3 = pool.register_account(
        AccountSlotConfig(account_id="account-3", profile_dir=str(tmp_path / "p3"))
    )
    await pool.ensure_started("account-3", visible=False)

    # Active running task occupying 1 tab on account-3
    live_m = hub.task_store.create_mission(instructions="active", backend_id="local")
    hub.task_store.mark_dispatched(live_m.task_id, account_id="account-3", status="running")
    hub.task_store.record_task_chat("account-3", live_m.task_id, "abcd1234ef567890")
    s3.tabs[f"default::{live_m.task_id}"] = TabSession(
        account_id="account-3",
        project_id="default",
        target_id="tab-live",
        tab_key=f"default::{live_m.task_id}",
        task_id=live_m.task_id,
        chat_url="https://gemini.google.com/app/abcd1234ef567890",
        session_id="sid-live",
    )

    # 1 falsely-deleted completed chat + 1 pending completed chat (first attempt returns sidebar_not_loaded!)
    old_m = hub.task_store.create_mission(instructions="old", backend_id="local")
    hub.task_store.record_task_chat("account-3", old_m.task_id, "1111222233334444")
    hub.task_store.complete_task(old_m.task_id, status="completed", summary="ok")
    hub.task_store.mark_chat_deleted("account-3", "1111222233334444")

    pend_m = hub.task_store.create_mission(instructions="pend", backend_id="local")
    hub.task_store.record_task_chat("account-3", pend_m.task_id, "5555666677778888")
    hub.task_store.complete_task(pend_m.task_id, status="completed", summary="ok")

    sched = BackgroundMissionScheduler(hub, pool, chat_gc_interval_s=0.05, chat_gc_batch_size=8)
    swept1 = await sched._sweep_expired_task_chats(now=500.0, busy_accounts={"account-3"})
    # 1111222233334444 was reconciled & deleted; 5555666677778888 returned sidebar_not_loaded so MUST stay undeleted!
    assert swept1 == {"account-3": 1}
    assert hub.task_store.list_recorded_chats("account-3") == ["5555666677778888"]
    assert "abcd1234ef567890" not in deleted_calls
    assert "aaaa9999bbbb8888" not in deleted_calls

    swept2 = await sched._sweep_expired_task_chats(now=565.0, busy_accounts={"account-3"})
    assert swept2 == {"account-3": 1}
    assert hub.task_store.list_recorded_chats("account-3") == []
    await be.close()
