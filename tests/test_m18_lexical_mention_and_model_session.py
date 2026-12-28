"""Regression tests for M18: Lexical @GemBridge chip + suffix injection and /app model session."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from gembridge.backends import LocalBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool
from gembridge.core import AccountSlotConfig, TaskCapsule, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.ui import ConfigStore, build_full_app


class _LexicalMockWS:
    """Simulates a live CDP WebSocket over Gemini Ultra's Lexical composer and connector tab."""

    def __init__(
        self,
        *,
        initial_targets: list[dict[str, Any]] | None = None,
        drop_first_insert_text: bool = False,
        stale_first_session: bool = False,
    ) -> None:
        import asyncio

        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self.closed = False
        self.composer_text = "@GemBridge@GemBridge"
        self.drop_first_insert_text = drop_first_insert_text
        self.stale_first_session = stale_first_session
        self._insert_calls = 0
        self._targets = list(
            initial_targets
            or [
                {
                    "targetId": "tgt-connectors",
                    "type": "page",
                    "url": "https://gemini.google.com/u/0/customize/connectors",
                }
            ]
        )
        self._session_urls: dict[str, str] = {
            f"sid-{t['targetId']}": str(t.get("url") or "") for t in self._targets
        }

    async def send(self, raw: str) -> None:
        msg = json.loads(raw)
        self.sent.append(msg)
        cid = msg["id"]
        method = msg["method"]
        params = msg.get("params") or {}
        sid = msg.get("sessionId")

        if self.stale_first_session and sid == "sid-dead":
            self.stale_first_session = False
            await self._queue.put(
                json.dumps(
                    {
                        "id": cid,
                        "error": {"code": -32001, "message": "Session with given id not found."},
                    }
                )
            )
            return

        if method == "Target.getTargets":
            result: dict[str, Any] = {"targetInfos": list(self._targets)}
        elif method == "Target.createTarget":
            new_tid = f"tgt-app-{len(self._targets) + 1}"
            url = str(params.get("url") or "https://gemini.google.com/app")
            self._targets.append({"targetId": new_tid, "type": "page", "url": url})
            self._session_urls[f"sid-{new_tid}"] = url
            result = {"targetId": new_tid}
        elif method == "Target.attachToTarget":
            tid = str(params["targetId"])
            result = {"sessionId": f"sid-{tid}"}
        elif method == "Input.dispatchKeyEvent":
            if params.get("type") == "keyDown":
                key = str(params.get("key") or "")
                if key == "Backspace":
                    self.composer_text = ""
                elif len(key) == 1 and params.get("modifiers") != 2:
                    self.composer_text += key
            result = {}
        elif method == "Input.insertText":
            self._insert_calls += 1
            if not (self.drop_first_insert_text and self._insert_calls == 1):
                self.composer_text += str(params.get("text") or "")
            result = {}
        elif method == "Runtime.evaluate":
            expr = str(params.get("expression") or "")
            page_url = self._session_urls.get(str(sid or ""), "https://gemini.google.com/app")
            if "String(location.href" in expr:
                result = {"result": {"value": page_url}}
            elif "data-model-option" in expr:
                if "/customize/" in page_url:
                    result = {"result": {"value": {"models": [], "account_email": "u4@example.com"}}}
                else:
                    result = {
                        "result": {
                            "value": {
                                "models": [
                                    {"label": "Helium"},
                                    {"label": "Neon"},
                                    {"label": "Carbon"},
                                ],
                                "account_email": "u4@example.com",
                            }
                        }
                    }
            elif "needs_retry" in expr:
                if "T_" in self.composer_text or "继续执行" in self.composer_text:
                    result = {"result": {"value": {"sent": True, "needs_retry": False}}}
                else:
                    result = {"result": {"value": {"sent": False, "needs_retry": True}}}
            elif "clicked_popup" in expr:
                result = {"result": {"value": {"ok": True, "clicked_popup": False}}}
            else:
                result = {"result": {"value": True}}
        else:
            result = {}

        await self._queue.put(json.dumps({"id": cid, "result": result}))

    async def recv(self) -> str:
        return await self._queue.get()

    async def close(self) -> None:
        self.closed = True


async def test_lexical_composer_clears_stale_draft_and_preserves_task_suffix() -> None:
    ws = _LexicalMockWS()
    cdp = CDPClient("ws://127.0.0.1:9323/devtools/browser/u4")
    cdp._ws = ws
    cdp._default_session_id = "sid-app"

    cap = TaskCapsule(
        task_id="T_474aeb82",
        project_id="qqbot",
        instructions="verify lexical dispatch",
        backend_id="local",
    )
    trig = await cdp.inject_task_trigger(cap)
    assert "T_474aeb82" in trig
    # Stale "@GemBridge@GemBridge" draft must be wiped before typing "@GemBridge" + suffix!
    assert ws.composer_text == (
        "@GemBridge 领取任务 #T_474aeb82 并调用 get_pending_task(task_id='T_474aeb82')"
    )
    methods = [m["method"] for m in ws.sent]
    assert "Input.dispatchKeyEvent" in methods
    assert "Input.insertText" in methods


async def test_lexical_suffix_retry_when_first_insert_dropped() -> None:
    ws = _LexicalMockWS(drop_first_insert_text=True)
    cdp = CDPClient("ws://127.0.0.1:9323/devtools/browser/u4")
    cdp._ws = ws
    cdp._default_session_id = "sid-app"

    cap = TaskCapsule(
        task_id="T_retry777",
        project_id="qqbot",
        instructions="verify retry",
        backend_id="local",
    )
    await cdp.inject_handoff_trigger(cap)
    insert_msgs = [m for m in ws.sent if m["method"] == "Input.insertText"]
    assert len(insert_msgs) == 2
    assert "T_retry777" in ws.composer_text
    assert "get_pending_task(task_id='T_retry777')" in ws.composer_text


async def test_send_continue_prompt_uses_cdp_insert_text_on_live_ws() -> None:
    ws = _LexicalMockWS()
    cdp = CDPClient("ws://127.0.0.1:9323/devtools/browser/u4")
    cdp._ws = ws
    cdp._default_session_id = "sid-app"

    ok = await cdp.send_continue_prompt("继续执行任务 #T_c1943667")
    assert ok is True
    assert ws.composer_text == "继续执行任务 #T_c1943667"


async def test_model_mode_recovers_from_connector_settings_or_stale_session(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    mock_ws = _LexicalMockWS(stale_first_session=True)

    async def cdp_factory(slot: Any) -> CDPClient:
        cli = CDPClient(f"ws://127.0.0.1:{slot.cdp_port}/devtools/browser/u4")
        cli._ws = mock_ws
        # Simulate stale / dead session or connector settings page left over from OAuth bind
        cli._default_session_id = "sid-dead"
        return cli

    pool = MultiAccountWorkerPool(
        cdp_factory=cdp_factory,
        storage_root=tmp_path / "browsers",
    )
    pool.register_account(
        AccountSlotConfig(account_id="account-4", profile_dir=str(tmp_path / "p4"))
    )
    cfg_store = ConfigStore(tmp_path / "st")
    app = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=pool,
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        resp = await client.post(
            "/api/accounts/account-4/model-mode",
            json={"model_mode": "custom", "custom_model_label": "Carbon"},
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["matched_model"] == "Carbon"
        assert data["candidates"] == ["Helium", "Neon", "Carbon"]
        # Must have opened a clean /app tab instead of scraping /customize/connectors!
        created = [m for m in mock_ws.sent if m["method"] == "Target.createTarget"]
        assert created and created[0]["params"]["url"] == "https://gemini.google.com/app"

    await be.close()
