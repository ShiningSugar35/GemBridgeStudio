"""Comprehensive unit and integration regression tests for Modules 1-8 + 3 Gemini Web Platform Fixes."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

from gembridge.backends.local import LocalBackend
from gembridge.browser.auto_allow import (
    build_auto_allow_js,
    build_sweep_pending_approvals_js,
    evaluate_auto_allow_candidate,
)
from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.gemini_link import open_gemini_page
from gembridge.browser.pool import MultiAccountWorkerPool, RalphLoopSupervisor
from gembridge.browser.usage import (
    build_usage_snapshot_from_raw,
    parse_usage_graphql,
)
from gembridge.browser.usage_ops import (
    USAGE_REFRESH_INTERVAL_S,
    USAGE_STALE_MAX_S,
)
from gembridge.core.models import AccountSlotConfig, WorkspaceRoot
from gembridge.gateway.auth import CapabilityAuth
from gembridge.gateway.catalog import (
    TOOL_CATALOG,
    list_tools_for_scope,
    validate_read_only_annotations,
)
from gembridge.gateway.mcp_hub import GemBridgeHub, create_app
from gembridge.gateway.router import (
    MAX_HOST_WAIT_TIMEOUT_S,
    classify_execution_mode,
    resolve_wait_timeout_s,
)
from gembridge.gateway.scheduler import BackgroundMissionScheduler
from gembridge.gateway.tools import TaskRuntimeStore
from gembridge.integrations import (
    StdioHubBridge,
    export_claude_code_mcp,
    export_codex_mcp,
    export_cursor_mcp,
    export_opencode_mcp,
)
from gembridge.ui.server import ConfigStore, build_full_app


async def test_m1_cdp_connect_disables_ping_and_evicts_dead_session_32001() -> None:
    captured_kwargs: dict[str, Any] = {}

    class _FakeWS:
        def __init__(self) -> None:
            self.sent: list[dict[str, Any]] = []
            self.closed = False

        async def send(self, raw: str) -> None:
            self.sent.append(json.loads(raw))

        async def recv(self) -> str:
            last = self.sent[-1]
            if last["method"] == "Target.attachToTarget":
                return json.dumps({"id": last["id"], "result": {"sessionId": "sid_dead"}})
            return json.dumps(
                {
                    "id": last["id"],
                    "error": {"code": -32001, "message": "Session with given id not found."},
                }
            )

        async def close(self) -> None:
            self.closed = True

    fake_ws = _FakeWS()

    async def _fake_connect(url: str, **kwargs: Any) -> _FakeWS:
        captured_kwargs["url"] = url
        captured_kwargs.update(kwargs)
        return fake_ws

    with patch("websockets.connect", side_effect=_fake_connect):
        client = CDPClient("ws://127.0.0.1:9320/devtools/browser/abc")
        await client.connect()
        assert captured_kwargs["ping_interval"] is None
        assert captured_kwargs["ping_timeout"] is None
        assert captured_kwargs["max_size"] == 8 * 1024 * 1024

        sid = await client.attach_to_target("t_1")
        assert sid == "sid_dead"
        assert client._page_session_id == "sid_dead"
        assert client._target_sessions["t_1"] == "sid_dead"

        with pytest.raises(RuntimeError, match="-32001"):
            await client.evaluate_js("1+1", session_id="sid_dead")

        assert client._default_session_id is None
        assert client._page_session_id is None
        assert "t_1" not in client._target_sessions


async def test_fix1_auto_allow_all_visibilities_dual_card_templates_priority_and_hardware_sweep(
    tmp_path: Path,
) -> None:
    # 1) Annotations convergence: ZERO tools expose destructiveHint=True or openWorldHint=True!
    assert validate_read_only_annotations(TOOL_CATALOG) is True
    for spec in TOOL_CATALOG:
        ann = spec.annotations.to_dict()
        assert ann["destructiveHint"] is False, spec.name
        assert ann["openWorldHint"] is False, spec.name

    # 2) Both card templates recognized; single/chat Allow beats Always Allow; non-GemBridge rejected!
    card_share = "要允许 Gemini 共享信息来完成任务吗？\nApply Atomic Changeset\n不允许\n始终允许\n允许一次"
    ok_once, tier_once = evaluate_auto_allow_candidate(
        "允许一次", card_share, ["GemBridge"], sibling_labels=["不允许", "始终允许", "允许一次"]
    )
    assert ok_once is True and tier_once == "primary"

    ok_always_deferred, reason_def = evaluate_auto_allow_candidate(
        "始终允许", card_share, ["GemBridge"], sibling_labels=["不允许", "始终允许", "允许一次"]
    )
    assert ok_always_deferred is False and reason_def == "deferred_to_primary"

    card_use = "要允许 Gemini 使用 GemBridge 吗？\n不允许\n允许"
    ok_allow, tier_allow = evaluate_auto_allow_candidate(
        "允许", card_use, ["GemBridge"], sibling_labels=["不允许", "允许"]
    )
    assert ok_allow is True and tier_allow == "primary"

    ok_deny, reason_deny = evaluate_auto_allow_candidate("不允许", card_use, ["GemBridge"])
    assert ok_deny is False and reason_deny == "deny_button"

    ok_foreign, reason_foreign = evaluate_auto_allow_candidate(
        "允许", "要允许 Gemini 共享信息来完成任务吗？\nGoogle Drive Workspace", ["GemBridge"]
    )
    assert ok_foreign is False and reason_foreign == "app_not_in_context"

    js = build_auto_allow_js(["GemBridge"])
    assert "__gembridgeAutoAllowInstalled" in js
    assert "gbApprovedAt" in js
    assert "MutationObserver" in js
    sweep_js = build_sweep_pending_approvals_js(["GemBridge"])
    assert "needs_cdp_click" in sweep_js

    # 3) visible=True AND visible=False, new tab, and ensure_live_cdp reconnect ALL install auto-allow!
    cdp_log: list[tuple[str, str | None]] = []

    def _make_tracking_client() -> CDPClient:
        async def _handler(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
            p = params or {}
            if method == "Browser.getVersion":
                return {"product": "Chrome"}
            if method == "Target.getTargets":
                return {
                    "targetInfos": [
                        {"type": "page", "targetId": "t_init", "url": "https://gemini.google.com/app"},
                        {"type": "page", "targetId": "t_new", "url": "https://gemini.google.com/app"},
                    ]
                }
            if method == "Target.createTarget":
                return {"targetId": "t_new"}
            if method == "Target.attachToTarget":
                return {"sessionId": f"sid_{p.get('targetId')}"}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                src = str(p.get("source") or "")
                if "__gembridgeAutoAllowInstalled" in src:
                    cdp_log.append(("auto_allow_new_doc", None))
            return {"result": {"value": "installed"}}

        return CDPClient("ws://127.0.0.1:9320/ws", command_handler=_handler)

    class _NoopIsolator:
        def supports_background_isolation(self) -> bool:
            return True

        def cleanup_profile_locks(self, _p: Path) -> None:
            return None

        def terminate(self, _proc: Any) -> None:
            return None

    factory_calls = 0

    async def _factory(_slot: Any) -> CDPClient:
        nonlocal factory_calls
        factory_calls += 1
        return _make_tracking_client()

    pool = MultiAccountWorkerPool(
        isolator=_NoopIsolator(),  # type: ignore[arg-type]
        cdp_factory=_factory,
        storage_root=tmp_path,
    )
    slot = pool.register_account(AccountSlotConfig(account_id="acct_v", email="v@example.com"))
    await pool.ensure_started("acct_v", visible=False)
    cnt_hidden = len(cdp_log)
    assert cnt_hidden >= 1

    # Switch to visible=True -> MUST ALSO install auto-allow!
    await pool.switch_account_visibility("acct_v", visible=True)
    cnt_visible = len(cdp_log)
    assert cnt_visible > cnt_hidden

    # New tab attachment -> MUST install auto-allow!
    await pool.ensure_project_tab("acct_v", "proj_a", task_id="T_1", force_fresh=True)
    cnt_new_tab = len(cdp_log)
    assert cnt_new_tab > cnt_visible

    # Simulate dead client and ensure_live_cdp in-place reconnect on visible=True -> MUST re-install auto-allow!
    slot.cdp_client = None
    reconnected = await pool.ensure_live_cdp(slot)
    assert reconnected is not None
    assert len(cdp_log) > cnt_new_tab

    # 4) RalphLoopSupervisor calls sweep_pending_approvals (with CDP Input.dispatchMouseEvent fallback)
    #    and suppresses "继续" prompt while approval card is pending!
    mouse_events: list[dict[str, Any]] = []
    continue_sent: list[str] = []

    async def _approval_cdp_handler(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        p = params or {}
        if method == "Input.dispatchMouseEvent":
            mouse_events.append(p)
            return {}
        if method == "Runtime.evaluate":
            expr = str(p.get("expression") or "")
            if "needs_cdp_click" in expr:
                return {
                    "result": {
                        "value": {
                            "pending": True,
                            "clicked": False,
                            "needs_cdp_click": True,
                            "x": 420,
                            "y": 510,
                            "tier": "primary",
                            "label": "允许一次",
                        }
                    }
                }
            if "const text =" in expr:
                continue_sent.append(expr)
                return {"result": {"value": True}}
            return {"result": {"value": False}}
        return {}

    approval_cdp = CDPClient("ws://127.0.0.1:9322/ws", command_handler=_approval_cdp_handler)
    store = TaskRuntimeStore(state_dir=tmp_path / "sup_state")
    m_app = store.create_mission(instructions="apply changeset", backend_id="local")
    store.mark_dispatched(m_app.task_id, account_id="acct_v", status="running")
    sup = RalphLoopSupervisor(store, dispatch_grace_s=0.0, min_continue_cooldown_s=0.0)
    updated_m = await sup.step_mission(m_app.mission_id, approval_cdp, account_id="acct_v")
    assert [e["type"] for e in mouse_events] == ["mouseMoved", "mousePressed", "mouseReleased"]
    assert mouse_events[1]["x"] == 420 and mouse_events[1]["y"] == 510
    assert continue_sent == []
    assert updated_m.checkpoints[-1]["action"] == "auto_approved_confirm_card"


async def test_fix2_and_fix3_no_temporary_chat_unconditional_high_thinking_and_in_tab_whitelist_delete(
    tmp_path: Path,
) -> None:
    eval_exprs: list[str] = []
    navigated_urls: list[str] = []
    deleted_in_session: list[tuple[str, str | None]] = []
    closed_targets: list[str] = []
    thinking_calls = 0

    async def _handler(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        nonlocal thinking_calls
        p = params or {}
        if method == "Browser.getVersion":
            return {"product": "Chrome"}
        if method == "Target.getTargets":
            return {
                "targetInfos": [
                    {"type": "page", "targetId": "t_blank", "url": "https://gemini.google.com/app"},
                    {"type": "page", "targetId": "t_work", "url": "https://gemini.google.com/app/c_taskchat99"},
                ]
            }
        if method == "Target.createTarget":
            navigated_urls.append(str(p.get("url") or ""))
            return {"targetId": "t_work"}
        if method == "Target.attachToTarget":
            return {"sessionId": f"sid_{p.get('targetId')}"}
        if method == "Target.closeTarget":
            closed_targets.append(str(p.get("targetId") or ""))
            return {"success": True}
        if method == "Runtime.evaluate":
            expr = str(p.get("expression") or "")
            eval_exprs.append(expr)
            if "thinking-option" in expr or "positional_bottom" in expr:
                thinking_calls += 1
                return {"result": {"value": {"ok": True, "selected": "High", "strategy": "positional_bottom"}}}
            if "String(location.href" in expr:
                return {"result": {"value": "https://gemini.google.com/app/c_taskchat99"}}
            if "const chatId =" in expr:
                deleted_in_session.append(("c_taskchat99", None))
                return {"result": {"value": {"deleted": True, "status": "deleted", "chat_id": "c_taskchat99"}}}
            if "data-generating" in expr or "accounts.google.com" in expr:
                return {"result": {"value": False}}
            return {"result": {"value": True}}
        return {}

    ws = tmp_path / "ws_f23"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "st_f23")
    pool = MultiAccountWorkerPool(
        cdp_factory=AsyncMock(return_value=CDPClient("ws://127.0.0.1:1/ws", command_handler=_handler)),
        storage_root=tmp_path / "br_f23",
    )
    pool.on_chat_recorded = hub.task_store.record_task_chat
    pool.on_chat_deleted = hub.task_store.mark_chat_deleted
    pool.list_whitelisted_chats = hub.task_store.list_recorded_chats
    pool.register_account(AccountSlotConfig(account_id="acct1", email="a1@example.com"))

    # Even with task_weight='fast', chat mode MUST unconditionally trigger select_highest_thinking_level
    # and NEVER use temporary-chat=true!
    m_fast_chat = hub.task_store.create_mission(
        instructions="quick fix",
        backend_id="local",
        task_weight="fast",
        execution_mode="chat",
    )
    cap_fast = hub.task_store.get_task(m_fast_chat.task_id)
    assert cap_fast is not None
    disp_chat = await pool.dispatch_task("acct1", cap_fast)
    assert disp_chat["status"] == "dispatched"
    assert "temporary_chat" not in disp_chat
    assert all("temporary-chat" not in u.lower() for u in navigated_urls)
    assert all("temp-chat-banner" not in e for e in eval_exprs)
    assert thinking_calls == 1

    # task mode MUST skip select_highest_thinking_level completely!
    m_task = hub.task_store.create_mission(
        instructions="cloud web task",
        backend_id="local",
        execution_mode="task",
    )
    cap_task = hub.task_store.get_task(m_task.task_id)
    assert cap_task is not None
    pool.unlock_single_project_session_limit = True
    await pool.dispatch_task("acct1", cap_task)
    assert thinking_calls == 1

    # Closing chat tab captures /app/c_taskchat99 into whitelist, deletes it in-place on that tab, and closes tab!
    closed_ok = await pool.close_task_tab("acct1", cap_fast.project_id, cap_fast.task_id)
    assert closed_ok is True
    assert len(deleted_in_session) == 1
    assert "t_blank" in closed_targets
    assert hub.task_store.list_recorded_chats("acct1") == []
    await be.close()


async def test_m1_open_gemini_page_skips_paused_account(tmp_path: Path) -> None:
    pool = MultiAccountWorkerPool(storage_root=tmp_path)
    s1 = pool.register_account(
        AccountSlotConfig(account_id="account-1", email="paused@example.com", enabled=True, paused=True)
    )
    s2 = pool.register_account(
        AccountSlotConfig(account_id="account-2", email="active@example.com", enabled=True, paused=False)
    )
    assert s1.paused is True and s2.paused is False

    async def _fake_ensure_started(aid: str, *, visible: bool = False) -> Any:
        slot = pool.slots[aid]
        slot.hibernated = False
        slot.visible = visible
        slot.cdp_client = CDPClient(
            "ws://127.0.0.1:1/ws",
            command_handler=AsyncMock(return_value={"result": {"value": "complete"}}),
        )
        return slot

    pool.ensure_started = _fake_ensure_started  # type: ignore[method-assign]
    res = await open_gemini_page(pool, "https://gemini.google.com/u/0/customize/connectors")
    assert res["account_id"] == "account-2"


async def test_m1_scheduler_monotonic_handshake_timeout_and_oauth_invalid_client_isolation(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "ws"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "state")
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser")

    s1 = pool.register_account(AccountSlotConfig(account_id="acct-1", paused=True))
    hub.dispatcher.availability_checker = lambda: (False, "all paused")
    hub.dispatcher.blocked_accounts_provider = lambda: [{"account_id": "acct-1", "reason": "paused"}]
    exhausted = await hub.dispatcher.call_tool(
        "dispatch_autonomous_mission",
        {"instructions": "fix bug"},
    )
    assert exhausted["status"] == "quota_exhausted"
    assert exhausted["fallback_to_host"] is True
    assert exhausted["blocked_accounts"] == [{"account_id": "acct-1", "reason": "paused"}]
    assert hub.task_store.pending_count() == 0

    s1.paused = False
    s1.config.paused = False
    pool.register_account(AccountSlotConfig(account_id="acct-2", paused=False))
    sched = BackgroundMissionScheduler(
        hub,
        pool,
        hard_handshake_timeout_s=90.0,
        oauth_invalid_client_isolate_s=45.0,
    )
    rec = hub.task_store.create_mission(instructions="implement feature", backend_id="local")
    t0 = time.monotonic()
    sched._dispatched_tasks.add(rec.task_id)
    sched._task_dispatched_at[rec.task_id] = t0
    hub.task_store.mark_dispatched(rec.task_id, account_id="acct-1", status="dispatched")
    s1.cdp_client = None
    s1.hibernated = True
    # Unattributed global invalid_client (e.g. a stale connector on another account)
    # must NOT prematurely isolate acct-1 or flip needs_human=True at 46s.
    hub.auth.record_invalid_client("gb_stale_other")
    hub.auth.last_invalid_client_at = t0 + 5.0
    await sched.supervise_missions(now=t0 + 46.0)
    cap_still_active = hub.task_store.get_task(rec.task_id)
    assert cap_still_active is not None
    assert cap_still_active.status == "dispatched"
    assert s1.needs_human is False

    # Attributed invalid_client specifically tied to acct-1 isolates ONLY acct-1 at 46s.
    hub.auth.record_invalid_client("gb_acct1_bad", account_id="acct-1")
    hub.auth._invalid_client_at_by_account["acct-1"] = t0 + 5.0
    await sched.supervise_missions(now=t0 + 46.0)
    cap_requeued = hub.task_store.get_task(rec.task_id)
    assert cap_requeued is not None
    assert cap_requeued.status == "pending"
    assert cap_requeued.account_id is None
    assert "acct-1" in (cap_requeued.metadata.get("excluded_accounts") or "")
    assert s1.needs_human is True
    assert pool.slots["acct-2"].needs_human is False

    sched._dispatched_tasks.add(rec.task_id)
    sched._task_dispatched_at[rec.task_id] = t0 + 50.0
    hub.task_store.mark_dispatched(rec.task_id, account_id="acct-2", status="dispatched")
    await sched.supervise_missions(now=t0 + 145.0)
    cap_failed = hub.task_store.get_task(rec.task_id)
    assert cap_failed is not None and cap_failed.status == "failed"
    wait_out = await hub.task_store.wait_for_tasks([rec.task_id], timeout_s=0.1)
    assert wait_out["all_done"] is True
    await be.close()


async def test_m2_oauth_grace_persistence_delete_mcp_204_session_rotation_and_restart_resume(
    tmp_path: Path,
) -> None:
    ws_main = tmp_path / "demo"
    ws_proj = tmp_path / "proj"
    ws_main.mkdir()
    ws_proj.mkdir()
    (ws_proj / "target.txt").write_text("hello rotation\n", encoding="utf-8")

    be_demo = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(ws_main), read_only=True, is_primary=True)]
    )
    be_proj = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(ws_proj), read_only=False, is_primary=True)]
    )
    state_dir = tmp_path / "app_state"
    oauth_file = state_dir / "oauth_state.json"
    auth1 = CapabilityAuth(hub_key="hub_k", auto_approve_oauth=True, store_path=oauth_file)
    client_meta = auth1.register_client(redirect_uris=["https://gemini.google.com/callback"])
    code_rec = auth1.issue_auth_code(
        client_id=client_meta.client_id,
        redirect_uri="https://gemini.google.com/callback",
        code_challenge="abc123",
        code_challenge_method="plain",
    )
    tok1 = auth1.exchange_code(
        code=code_rec.code,
        client_id=client_meta.client_id,
        redirect_uri="https://gemini.google.com/callback",
        code_verifier="abc123",
    )
    tok2 = auth1.refresh_access_token(tok1.refresh_token, client_id=client_meta.client_id)

    auth2 = CapabilityAuth(hub_key="hub_k", auto_approve_oauth=True, store_path=oauth_file)
    assert client_meta.client_id in auth2.clients
    replayed = auth2.refresh_access_token(tok1.refresh_token, client_id=client_meta.client_id)
    assert replayed.access_token == tok2.access_token
    assert auth2.validate_hub(None, authorization=f"Bearer {tok1.access_token}") is True

    hub = GemBridgeHub(
        {"local": be_demo, "proj-be": be_proj},
        default_backend_id="local",
        auth=auth2,
        state_dir=state_dir,
    )
    rec = hub.task_store.create_mission(
        instructions="update target.txt",
        backend_id="proj-be",
        scope_paths=["target.txt"],
    )
    hub.task_store.mark_dispatched(rec.task_id, account_id="acct-1", status="dispatched")
    app = create_app(hub)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as ac:
        r_claim = await ac.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {tok2.access_token}",
                "Mcp-Session-Id": "sess_A",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "get_pending_task", "arguments": {"task_id": rec.task_id}},
            },
        )
        assert r_claim.status_code == 200

        r_del = await ac.delete("/mcp", headers={"Mcp-Session-Id": "sess_A"})
        assert r_del.status_code == 204
        assert not any(e.get("event") == "auth/401" for e in (hub.flight.tail(20) if hub.flight else []))

        r_read = await ac.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {tok2.access_token}",
                "Mcp-Session-Id": "sess_B",
            },
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"path": "target.txt"}},
            },
        )
        assert r_read.status_code == 200
        read_res = r_read.json()["result"]
        assert read_res["isError"] is False
        assert "hello rotation" in read_res["structuredContent"]["content"]

        await hub.dispatcher.call_tool(
            "apply_changeset",
            {
                "operations": [{"op": "write", "path": "target.txt", "content": "persisted v2\n"}],
            },
            mcp_session_id="sess_B",
        )
        await hub.dispatcher.call_tool(
            "save_task_checkpoint",
            {"next_steps": "run final verification"},
            mcp_session_id="sess_B",
        )

    restarted_store = TaskRuntimeStore(state_dir=state_dir)
    resumed_cap = restarted_store.get_task(rec.task_id)
    resumed_mission = restarted_store.get_mission(rec.mission_id)
    assert resumed_cap is not None
    assert resumed_cap.status == "pending"
    assert resumed_cap.metadata.get("resumed_after_restart") == "true"
    assert resumed_cap.metadata.get("handoff_baton")
    assert resumed_mission is not None and resumed_mission.status == "queued"
    restored_ledger = restarted_store.get_existing_ledger(rec.task_id)
    assert restored_ledger is not None and len(restored_ledger.changed_files()) == 1

    await be_demo.close()
    await be_proj.close()


async def test_m3_silent_usage_graphql_and_dom_dual_channel_and_15min_throttle() -> None:
    assert USAGE_REFRESH_INTERVAL_S == 900.0
    assert USAGE_STALE_MAX_S == 1800.0

    gql_payload = {
        "data": {
            "viewer": {
                "if_can_see_usage_limits": {
                    "rpcs": {
                        "getUsageInfo": {
                            "windows": [
                                {"windowType": "FIVE_HOUR", "usedPercent": 38, "resetText": "Resets in 2h 15m"},
                                {"windowType": "WEEKLY", "usedPercent": 64, "resetText": "Resets Mon 09:00"},
                            ]
                        }
                    }
                }
            }
        }
    }
    parsed = parse_usage_graphql(gql_payload)
    assert parsed["current_usage"] == "38% used (Resets in 2h 15m)"
    assert parsed["weekly_limit"] == "64% used (Resets Mon 09:00)"

    snap_gql = build_usage_snapshot_from_raw({"ok": True, "graphql": [gql_payload]}, now=1000.0)
    assert snap_gql.ok is True
    assert "38%" in (snap_gql.current_usage or "")
    assert "64%" in (snap_gql.weekly_limit or "")

    snap_dom = build_usage_snapshot_from_raw(
        {"ok": True, "text": "Current usage\n12% used\nWeekly limit\n45% used"},
        now=1000.0,
    )
    assert snap_dom.ok is True
    assert snap_dom.current_usage == "12% used"
    assert snap_dom.weekly_limit == "45% used"


def test_m4_frontend_static_contract() -> None:
    static_dir = Path(__file__).resolve().parents[1] / "src" / "gembridge" / "ui" / "static"
    index_html = (static_dir / "index.html").read_text(encoding="utf-8")
    app_js = (static_dir / "app.js").read_text(encoding="utf-8")

    for forbidden in (
        "btn-toggle-auto-cleanup",
        "data-cleanup-chats",
        "data-acct-quota-action",
        "data-acct-reserve-save",
    ):
        assert forbidden not in index_html
        assert forbidden not in app_js

    assert '"用量获取失败"' in app_js
    assert '"用量未刷新"' in app_js
    assert "scheduleAutoSaveReserve" in app_js
    assert "150" in app_js


async def test_m5_smart_router_negation_guard_adaptive_wait_18_24_and_circuit_breaker(
    tmp_path: Path,
) -> None:
    assert MAX_HOST_WAIT_TIMEOUT_S == 10800.0
    assert resolve_wait_timeout_s(None, ["chat"]) == 300.0
    assert resolve_wait_timeout_s(None, ["chat", "task"]) == 10800.0
    assert resolve_wait_timeout_s(0, ["task"]) == 0.0

    assert (
        classify_execution_mode(
            instructions="修复本地 pytest 单元测试，严禁外网、禁止联网搜索，仅请求 http://127.0.0.1:18765/health",
        )
        == "chat"
    )
    assert (
        classify_execution_mode(
            instructions="查阅在线官方文档 https://ai.google.dev/gemini-api/docs 对比参数变更",
        )
        == "task"
    )
    assert (
        classify_execution_mode(
            instructions="大型跨模块架构重构",
            scope_paths=["m1", "m2", "m3", "m4", "m5", "m6"],
        )
        == "task"
    )

    ws = tmp_path / "ws5"
    ws.mkdir()
    (ws / "a.py").write_text("x = 1\n", encoding="utf-8")
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "st5")
    rec = hub.task_store.create_mission(instructions="edit a.py", backend_id="local")
    assert rec.max_turns == 20
    await hub.dispatcher.call_tool(
        "get_pending_task", {"task_id": rec.task_id}, mcp_session_id="s_1"
    )
    last_out: dict[str, Any] = {}
    for idx in range(18):
        last_out = await hub.dispatcher.call_tool(
            "read_file",
            {"path": "a.py", "task_id": rec.task_id},
            mcp_session_id=f"rotated_sess_{idx}",
        )
    assert "_budget_warning" in last_out
    assert "18/24" in last_out["_budget_warning"]

    for _ in range(3):
        out_cmd = await hub.dispatcher.call_tool(
            "exec_command",
            {
                "task_id": rec.task_id,
                "command": 'python -c "import sys; print(\'FAILED test_x.py::test_1 - AssertionError\'); sys.exit(1)"',
            },
        )
    cap_tripped = hub.task_store.get_task(rec.task_id)
    assert cap_tripped is not None and cap_tripped.status == "failed"
    receipt = hub.task_store.get_receipt(rec.task_id)
    assert receipt is not None and "[NEEDS_HOST_TAKEOVER]" in receipt.summary
    assert out_cmd.get("circuit_breaker_tripped") is True

    rec2 = hub.task_store.create_mission(instructions="stuck worker", backend_id="local")
    hub.task_store.mark_dispatched(rec2.task_id, account_id="acct-1", status="running")
    sup = RalphLoopSupervisor(
        hub.task_store, dispatch_grace_s=0.0, min_continue_cooldown_s=0.0
    )
    idle_cdp = CDPClient(
        "ws://127.0.0.1:1/ws",
        command_handler=AsyncMock(return_value={"result": {"value": False}}),
    )
    await sup.step_mission(rec2.mission_id, idle_cdp, account_id="acct-1")
    await sup.step_mission(rec2.mission_id, idle_cdp, account_id="acct-1")
    hub.task_store.mark_dispatched(rec2.task_id, account_id="acct-1", status="running")
    await sup.step_mission(rec2.mission_id, idle_cdp, account_id="acct-1")
    m2_after = hub.task_store.get_mission(rec2.mission_id)
    assert m2_after is not None and m2_after.status == "failed"
    r2 = hub.task_store.get_receipt(rec2.task_id)
    assert r2 is not None and "[NEEDS_HOST_TAKEOVER]" in r2.summary
    await be.close()


async def test_m6_multi_host_exporters_and_stdio_auto_workspace_discovery(tmp_path: Path) -> None:
    home = tmp_path / "home"
    proj = tmp_path / "my_proj"
    home.mkdir()
    proj.mkdir()

    codex_toml = export_codex_mcp(proj, home_dir=home, hub_url="http://127.0.0.1:18765", hub_key="hk")
    toml_text = codex_toml.read_text(encoding="utf-8")
    assert "[mcp_servers.gembridge]" in toml_text
    assert "tool_timeout_sec = 10800" in toml_text
    assert "startup_timeout_sec = 30" in toml_text
    assert "GEMBRIDGE:START" in (home / ".codex" / "AGENTS.md").read_text(encoding="utf-8")

    claude_mcp = export_claude_code_mcp(proj, home_dir=home, hub_key="hk")
    assert claude_mcp.is_file()
    settings = json.loads((proj / ".claude" / "settings.local.json").read_text(encoding="utf-8"))
    assert "mcp__gembridge__*" in settings["permissions"]["allow"]
    assert "GEMBRIDGE:START" in (proj / "CLAUDE.md").read_text(encoding="utf-8")

    oc_cfg = export_opencode_mcp(proj, home_dir=home, hub_key="hk")
    oc_data = json.loads(oc_cfg.read_text(encoding="utf-8"))
    srv = oc_data["mcp"]["servers"]["gembridge"]
    assert srv["codemode"] is False
    assert srv["timeout"] == {"connect": 30000, "execution": 10800000}

    cur_cfg = export_cursor_mcp(proj, hub_key="hk")
    assert cur_cfg.is_file()
    assert (proj / ".cursor" / "rules" / "gembridge.mdc").is_file()

    demo = tmp_path / "demo_ro"
    demo.mkdir()
    be_ro = LocalBackend([WorkspaceRoot(root_id="main", path=str(demo), read_only=True, is_primary=True)])
    hub = GemBridgeHub(
        {"local": be_ro},
        default_backend_id="local",
        auth=CapabilityAuth(hub_key="hk"),
        state_dir=tmp_path / "st6",
    )
    app = create_app(hub)
    bridge = StdioHubBridge(
        hub_url="http://127.0.0.1:18765",
        hub_key="hk",
        transport=httpx.ASGITransport(app=app),
        workspace_dir=proj,
    )
    init_resp = await bridge.handle_message(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
    )
    assert init_resp is not None
    instructions = init_resp["result"]["instructions"]
    assert "delegate_to_gemini" in instructions and len(instructions) <= 600
    disp_out = await bridge.handle_tool_call(
        "delegate_to_gemini",
        {"instructions": "refactor module", "wait_timeout_s": 0},
    )
    assert disp_out["backend_id"].startswith("ws-")
    assert disp_out["execution_mode"] == "chat"
    await be_ro.close()


async def test_m7_pipeline2_lean_tools_anti_recursion_and_spawn_then_claim_relay(
    tmp_path: Path,
) -> None:
    pub_names = {t["name"] for t in list_tools_for_scope("hub", is_public_alias=True)}
    worker_names = {t["name"] for t in list_tools_for_scope("worker")}
    assert "orchestrate_subtasks" in pub_names
    assert "relay_main_agent" in pub_names
    assert "dispatch_autonomous_mission" not in pub_names
    assert "orchestrate_subtasks" not in worker_names
    assert "relay_main_agent" not in worker_names

    ws = tmp_path / "ws7"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "st7")

    w_rec = hub.task_store.create_mission(instructions="worker job", backend_id="local")
    await hub.dispatcher.call_tool(
        "get_pending_task", {"task_id": w_rec.task_id}, mcp_session_id="worker_sid"
    )
    from gembridge.core.security import SecurityError

    with pytest.raises(SecurityError, match="recursion|Worker"):
        await hub.dispatcher.call_tool(
            "orchestrate_subtasks",
            {"tasks": [{"instructions": "fork bomb"}]},
            mcp_session_id="worker_sid",
        )

    events: list[str] = []

    async def _fake_spawner(relay: dict[str, Any]) -> dict[str, Any]:
        events.append(f"spawn_new_tab:{relay['relay_id']}")
        return {"account_id": "acct-1", "old_target_id": "old_tab_1", "old_chat_id": "c_old12345678"}

    async def _fake_claimer(relay: dict[str, Any]) -> dict[str, Any]:
        events.append(f"kill_old_tab:{relay.get('old_target_id')}")
        return {"closed": True, "deleted_chat": relay.get("old_chat_id")}

    hub.dispatcher.main_relay_spawner = _fake_spawner
    hub.dispatcher.main_relay_claimer = _fake_claimer

    main_out: dict[str, Any] = {}
    for _ in range(16):
        main_out = await hub.dispatcher.call_tool(
            "list_workspaces", {}, mcp_session_id="main_sid"
        )
    assert "_main_relay_warning" in main_out

    orch = await hub.dispatcher.call_tool(
        "orchestrate_subtasks",
        {"tasks": [{"instructions": "build sub1"}], "wait_timeout_s": 0},
        mcp_session_id="main_sid",
    )
    sub_tid = orch["dispatched"][0]["task_id"]
    spawn_res = await hub.dispatcher.call_tool(
        "relay_main_agent",
        {
            "action": "spawn",
            "goal": "complete full system",
            "completed_summary": "module A done",
            "remaining_plan": "verify sub1",
            "active_subtask_ids": [sub_tid],
        },
        mcp_session_id="main_sid",
    )
    assert spawn_res["status"] == "relay_spawned"
    relay_id = spawn_res["relay_id"]
    await asyncio.sleep(0.05)
    assert f"spawn_new_tab:{relay_id}" in events
    assert not any(e.startswith("kill_old_tab:") for e in events)

    hub.task_store.complete_task(sub_tid, status="completed", summary="sub1 verified")
    claim_res = await hub.dispatcher.call_tool(
        "relay_main_agent",
        {"action": "claim", "relay_id": relay_id},
        mcp_session_id="new_main_sid",
    )
    assert claim_res["status"] == "claimed"
    assert claim_res["goal"] == "complete full system"
    assert any(e.startswith("kill_old_tab:") for e in events)
    assert claim_res["subtasks"]["all_done"] is True

    probe_wakes = 0

    async def _counting_factory(_slot: Any) -> CDPClient:
        nonlocal probe_wakes
        probe_wakes += 1
        return CDPClient("ws://127.0.0.1:1/ws", command_handler=AsyncMock(return_value={}))

    pool = MultiAccountWorkerPool(cdp_factory=_counting_factory, storage_root=tmp_path / "br7")
    pool.register_account(AccountSlotConfig(account_id="acct-no-email", email=None))
    full_app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "st7"),
        worker_pool=pool,
        enable_scheduler=False,
    )
    with TestClient(full_app, base_url="http://127.0.0.1:18765"):
        await asyncio.sleep(0.05)
    assert probe_wakes == 0
    await be.close()


async def test_m8_zero_prompt_host_and_pipeline_auto_detection_with_session_rotation(
    tmp_path: Path,
) -> None:
    from gembridge.core.security import SecurityError
    from gembridge.integrations.hosts import detect_host_environment

    # 1. Deterministic Pipeline-1 Host fingerprinting across all 5 supported Agent environments
    assert detect_host_environment({"name": "OpenAI-Codex-Desktop"}, {}) == "chatgpt_codex"
    assert detect_host_environment({}, {"CODEX_HOME": "C:/Users/u/.codex"}) == "chatgpt_codex"
    assert detect_host_environment({"name": "claude-code"}, {}) == "claude_code"
    assert detect_host_environment({"name": "opencode-cli"}, {}) == "opencode"
    assert detect_host_environment({"name": "antigravity"}, {}) == "antigravity"
    assert detect_host_environment({}, {"AGY_SESSION": "1"}) == "antigravity_cli"
    assert detect_host_environment({"name": "cursor-ide"}, {}) == "cursor"

    ws = tmp_path / "ws_env"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be},
        auth=CapabilityAuth(hub_key="env-hk"),
        state_dir=tmp_path / "st_env",
    )
    app = create_app(hub)

    # 2. Pipeline-1 StdioHubBridge auto-detects clientInfo -> stamps X-GemBridge-Host-Env & _gembridge_env
    bridge = StdioHubBridge(
        hub_url="http://127.0.0.1:18765",
        hub_key="env-hk",
        transport=httpx.ASGITransport(app=app),
        workspace_dir=ws,
    )
    init_msg = await bridge.handle_message(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "clientInfo": {"name": "codex-desktop", "version": "26.12"},
            },
        }
    )
    assert init_msg is not None
    assert "chatgpt_codex" in init_msg["result"]["instructions"]
    assert len(init_msg["result"]["instructions"]) <= 600
    accts = await bridge.handle_tool_call("list_worker_accounts", {})
    assert accts["_gembridge_env"]["pipeline"] == "pipeline_1_host"
    assert accts["_gembridge_env"]["host_env"] == "chatgpt_codex"

    # 3. Pipeline-2 Gemini Web/App auto-detection + rotation-proof 16/24 relay warning + same-account coexistence
    first_p2 = await hub.dispatcher.call_tool(
        "list_workspaces",
        {},
        mcp_session_id="rot_sid_1",
        auth_fingerprint="fp_acct2",
        oauth_client_id="gb_acct2",
        is_public_alias=True,
    )
    assert first_p2["_gembridge_env"]["pipeline"] == "pipeline_2_gemini_main"
    assert first_p2["_gembridge_env"]["turn_budget"] == "1/24"

    # Rotate mcp_session_id on EVERY call (simulating Gemini Web Streamable HTTP behavior)
    last_p2: dict[str, Any] = {}
    for idx in range(2, 17):
        last_p2 = await hub.dispatcher.call_tool(
            "list_tree",
            {"path": "."},
            mcp_session_id=f"rot_sid_{idx}",
            auth_fingerprint="fp_acct2",
            oauth_client_id="gb_acct2",
            is_public_alias=True,
        )
    assert "_main_relay_warning" in last_p2
    assert "16/24" in last_p2["_main_relay_warning"]

    # Same-account Worker running concurrently while Main Agent launches Wave 1 & Wave 2
    wave1 = await hub.dispatcher.call_tool(
        "orchestrate_subtasks",
        {"tasks": [{"instructions": "subtask on same account"}], "wait_timeout_s": 0},
        mcp_session_id="rot_sid_17",
        auth_fingerprint="fp_acct2",
        oauth_client_id="gb_acct2",
        is_public_alias=True,
    )
    sub_tid = wave1["dispatched"][0]["task_id"]
    await hub.dispatcher.call_tool(
        "get_pending_task",
        {"task_id": sub_tid},
        mcp_session_id="worker_tab_sid",
        auth_fingerprint="fp_acct2",
        oauth_client_id="gb_acct2",
        is_public_alias=True,
    )
    with pytest.raises(SecurityError):
        await hub.dispatcher.call_tool(
            "orchestrate_subtasks",
            {"tasks": [{"instructions": "worker recursion"}]},
            mcp_session_id="worker_tab_sid",
            auth_fingerprint="fp_acct2",
            oauth_client_id="gb_acct2",
            is_public_alias=True,
        )
    # Main Agent on a newly rotated session on the SAME OAuth account can still launch Wave 2!
    wave2 = await hub.dispatcher.call_tool(
        "orchestrate_subtasks",
        {"tasks": [{"instructions": "wave 2 from main"}], "wait_timeout_s": 0},
        mcp_session_id="rot_sid_18",
        auth_fingerprint="fp_acct2",
        oauth_client_id="gb_acct2",
        is_public_alias=True,
    )
    assert wave2["count"] == 1
    await be.close()
