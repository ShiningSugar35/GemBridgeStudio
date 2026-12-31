"""Regression tests for M26: RPC flush before tab close, Ultra /agent GC fallback, claim-time chat capture, and body-probe backfill."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from gembridge.backends import LocalBackend
from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool, TabSession
from gembridge.core.models import WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub


def test_delete_conversation_js_flushes_750ms_and_guards_topbar_current_chat() -> None:
    captured_js: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured_js.append(str((params or {}).get("expression") or ""))
            return {
                "result": {
                    "value": {
                        "deleted": True,
                        "status": "deleted",
                        "chat_id": "3dea42d0f142657f",
                    }
                }
            }
        return {}

    cdp = CDPClient("ws://127.0.0.1:9322/ws", command_handler=handler)
    res = asyncio.run(cdp.delete_conversation("3dea42d0f142657f"))
    assert res["deleted"] is True
    js = captured_js[-1]
    assert "clickDeleteInOpenMenu(false)" in js
    assert "clickDeleteInOpenMenu(true)" in js
    assert "await sleep(750);" in js
    assert "expectDomLink ? (!findAnyDomLink()) : (!findAnyDomLink() && !isCurrentChat())" in js


async def test_gc_tab_emulates_desktop_viewport_and_switches_to_agent_page_when_app_has_no_sidebar(
    tmp_path: Path,
) -> None:
    nav_urls: list[str] = []
    emulated: list[dict[str, Any]] = []

    class _UltraAgentFakeCDP:
        def __init__(self) -> None:
            self._ws = SimpleNamespace(closed=False)
            self._handler = None
            self._target_sessions: dict[str, str] = {}

        async def create_tab(self, url: str = "about:blank") -> str:
            _ = url
            return "gc-tab-agent"

        async def attach_to_target(self, target_id: str) -> str:
            _ = target_id
            return "sid-agent"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def activate_target(self, target_id: str) -> None:
            _ = target_id

        async def send(
            self,
            method: str,
            params: dict[str, Any] | None = None,
            *,
            session_id: str | None = None,
        ) -> dict[str, Any]:
            _ = session_id
            if method == "Emulation.setDeviceMetricsOverride":
                emulated.append(dict(params or {}))
            elif method == "Page.navigate":
                nav_urls.append(str((params or {}).get("url") or ""))
            return {}

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 8.0
        ) -> bool:
            _ = (session_id, timeout_s)
            return True

        async def evaluate_js(
            self, expression: str, *, session_id: str | None = None
        ) -> Any:
            _ = (expression, session_id)
            return True  # /app had 0 sidebar links and <a href="/agent"> exists

        async def scan_sidebar_conversations(
            self, *, session_id: str | None = None
        ) -> list[dict[str, str]]:
            _ = session_id
            return [{"chat_id": "3dea42d0f142657f", "label": "工具中转测试收尾"}]

        async def close_tab(self, target_id: str) -> None:
            _ = target_id

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    s3 = pool.register_account(AccountSlotConfig(account_id="account-3", email="a3@example.com"))
    s3.cdp_client = _UltraAgentFakeCDP()  # type: ignore[assignment]
    s3.hibernated = False

    items = await pool.scan_account_sidebar_chats("account-3")
    assert len(items) == 1
    assert emulated and emulated[0]["width"] == 1440 and emulated[0]["mobile"] is False
    assert nav_urls == ["https://gemini.google.com/app", "https://gemini.google.com/agent"]


async def test_claim_time_chat_capture_and_body_probe_recovers_renamed_orphans_without_touching_personal(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    st_dir = tmp_path / "st"
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=st_dir)

    probed_cids: list[str] = []

    class _ProbeCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9323/ws")

        async def get_current_url(self, *, session_id: str | None = None) -> str | None:
            _ = session_id
            return "https://gemini.google.com/app/aaaa111122223333"

        async def probe_conversation_gembridge_task_id(
            self, chat_id: str, *, session_id: str | None = None
        ) -> str | None:
            _ = session_id
            probed_cids.append(chat_id)
            if chat_id == "c882d847859ea653":
                return "T_deadbeef"
            return None  # Personal human chat

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browsers")
    s4 = pool.register_account(AccountSlotConfig(account_id="account-4", email="a4@example.com"))
    s4.cdp_client = _ProbeCDP()
    s4.hibernated = False

    sched = BackgroundMissionScheduler(hub, pool)
    sched._loop = asyncio.get_running_loop()
    sched._wake_event = asyncio.Event()

    # 1) Claiming an active task immediately captures its /app/<chat_id> into task_chat_history.json
    m_live = hub.task_store.create_mission(instructions="work", backend_id="local")
    hub.task_store.mark_dispatched(m_live.task_id, account_id="account-4", status="dispatched")
    s4.tabs[f"default::{m_live.task_id}"] = TabSession(
        account_id="account-4",
        project_id="default",
        target_id="t-live",
        tab_key=f"default::{m_live.task_id}",
        task_id=m_live.task_id,
        chat_url="https://gemini.google.com/app",
        session_id="sid-live",
    )
    hub.task_store.claim_pending_task(
        worker_slot="account-4", task_id=m_live.task_id, mcp_session_id="sess-1"
    )
    await asyncio.sleep(0.35)
    all_recorded = hub.task_store.list_recorded_chats(
        "account-4", only_undeleted=False, only_terminal=False
    )
    assert "aaaa111122223333" in all_recorded

    # 2) Auto-renamed unrecorded orphan task chat vs personal chat:
    sidebar_items = [
        {"chat_id": "c882d847859ea653", "label": "微信屏蔽校验修复"},
        {"chat_id": "ffff000011112222", "label": "个人科研周报整理"},
    ]
    unclass = hub.task_store.unclassified_sidebar_chats("account-4", sidebar_items)
    assert unclass == ["c882d847859ea653", "ffff000011112222"]
    probe_res = await pool.probe_unrecorded_sidebar_chats("account-4", unclass)
    recovered = hub.task_store.apply_probed_sidebar_chats("account-4", probe_res)
    assert recovered == ["c882d847859ea653"]
    assert "c882d847859ea653" in hub.task_store.list_recorded_chats("account-4")
    assert "ffff000011112222" not in hub.task_store.list_recorded_chats(
        "account-4", only_undeleted=False, only_terminal=False
    )

    # Personal chat is cached in verified_personal_chats.json so it is NEVER probed again!
    unclass_again = hub.task_store.unclassified_sidebar_chats("account-4", sidebar_items)
    assert unclass_again == []
    await be.close()
