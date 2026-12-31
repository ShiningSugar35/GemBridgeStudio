"""Regression tests for M25: visibility lock before /app navigation on temporary GC tabs (bard-sidenav LCP)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool


async def test_gc_temp_tab_installs_visibility_lock_before_gemini_navigation(
    tmp_path: Path,
) -> None:
    events: list[str] = []

    class _LiveWsFakeCDP:
        def __init__(self) -> None:
            self._ws = SimpleNamespace(closed=False)
            self._handler = None
            self._target_sessions: dict[str, str] = {}

        async def create_tab(self, url: str = "https://gemini.google.com/app") -> str:
            events.append(f"create_tab:{url}")
            return "gc-tab-1"

        async def attach_to_target(self, target_id: str) -> str:
            events.append(f"attach:{target_id}")
            return "sid-gc-1"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            events.append(f"vis_lock:{session_id}")

        async def activate_target(self, target_id: str) -> None:
            events.append(f"activate:{target_id}")

        async def send(
            self,
            method: str,
            params: dict[str, Any] | None = None,
            *,
            session_id: str | None = None,
        ) -> dict[str, Any]:
            if method == "Page.navigate":
                events.append(f"navigate:{(params or {}).get('url')}:{session_id}")
            return {}

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 8.0
        ) -> bool:
            _ = timeout_s
            events.append(f"ready:{session_id}")
            return True

        async def delete_conversation(
            self,
            chat_id: str,
            *,
            session_id: str | None = None,
            timeout_s: float = 4.5,
        ) -> dict[str, Any]:
            _ = timeout_s
            events.append(f"delete:{chat_id}:{session_id}")
            return {"deleted": True, "status": "deleted", "chat_id": chat_id}

        async def scan_sidebar_conversations(
            self, *, session_id: str | None = None
        ) -> list[dict[str, str]]:
            events.append(f"scan:{session_id}")
            return [{"chat_id": "bf489a15c4a161b0", "label": "@GemBridge 领取任务 #T_1234abcd"}]

        async def close_tab(self, target_id: str) -> None:
            events.append(f"close:{target_id}")

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    s2 = pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    s2.cdp_client = _LiveWsFakeCDP()  # type: ignore[assignment]
    s2.hibernated = False
    s2.visible = False

    res = await pool.delete_recorded_chats("account-2", ["bf489a15c4a161b0"])
    assert res["deleted"] == ["bf489a15c4a161b0"]
    assert events.index("create_tab:about:blank") < events.index("vis_lock:sid-gc-1")
    assert events.index("vis_lock:sid-gc-1") < events.index(
        "navigate:https://gemini.google.com/app:sid-gc-1"
    )
    assert events.index("navigate:https://gemini.google.com/app:sid-gc-1") < events.index(
        "delete:bf489a15c4a161b0:sid-gc-1"
    )

    events.clear()
    scanned = await pool.scan_account_sidebar_chats("account-2")
    assert len(scanned) == 1
    assert events.index("vis_lock:sid-gc-1") < events.index(
        "navigate:https://gemini.google.com/app:sid-gc-1"
    )


def test_delete_conversation_js_polls_hydration_even_when_sidenav_already_open() -> None:
    captured_js: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured_js.append(str((params or {}).get("expression") or ""))
            return {
                "result": {
                    "value": {
                        "deleted": True,
                        "status": "deleted",
                        "chat_id": "bf489a15c4a161b0",
                    }
                }
            }
        return {}

    import asyncio

    cdp = CDPClient("ws://127.0.0.1:9321/ws", command_handler=handler)
    asyncio.run(cdp.delete_conversation("bf489a15c4a161b0"))
    js = captured_js[-1]
    assert "clickedOpen" in js
    assert "while (Date.now() < openDl && visibleSidebarLinks().length === 0)" in js
