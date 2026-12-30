"""Regression tests for M22: cold OAuth handshake warmup, 35s retry alignment, and anti-false-latch."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from gembridge.backends import LocalBackend
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool
from gembridge.core.models import WorkspaceRoot
from gembridge.gateway.auth import OAUTH_TOKEN_TTL_S, CapabilityAuth
from gembridge.gateway.mcp_hub import GemBridgeHub
from gembridge.gateway.scheduler import HANDSHAKE_CHECK_INTERVAL_S, BackgroundMissionScheduler


def _make_fake_cdp(triggers: list[str] | None = None) -> Any:
    next_id = [0]
    live_targets: list[str] = ["tab-init"]

    async def _create_tab(_url: str = "https://gemini.google.com/app") -> str:
        next_id[0] += 1
        tid = f"tab-{next_id[0]}"
        live_targets.append(tid)
        return tid

    async def _close_tab(tid: str) -> None:
        if tid in live_targets:
            live_targets.remove(tid)

    async def _list_targets() -> list[dict[str, str]]:
        return [
            {"targetId": t, "type": "page", "url": "https://gemini.google.com/app"}
            for t in live_targets
        ]

    async def _inject_trigger(
        capsule: Any, *, app_name: str = "GemBridge", session_id: str | None = None
    ) -> str:
        _ = (app_name, session_id)
        txt = f"@GemBridge #{capsule.task_id}"
        if triggers is not None:
            triggers.append(txt)
        return txt

    return SimpleNamespace(
        ensure_page_session=AsyncMock(return_value="sid-init"),
        install_visibility_lock=AsyncMock(return_value=None),
        evaluate_js=AsyncMock(return_value=None),
        send=AsyncMock(return_value={}),
        create_tab=AsyncMock(side_effect=_create_tab),
        close_tab=AsyncMock(side_effect=_close_tab),
        list_targets=AsyncMock(side_effect=_list_targets),
        attach_to_target=AsyncMock(side_effect=lambda tid: f"sid-{tid}"),
        activate_target=AsyncMock(return_value=None),
        wait_for_page_ready=AsyncMock(return_value=None),
        check_needs_human_auth=AsyncMock(return_value=False),
        detect_signed_in_email=AsyncMock(return_value="worker@example.com"),
        prepare_session_mode=AsyncMock(return_value=None),
        select_highest_thinking_level=AsyncMock(return_value=None),
        inject_task_trigger=AsyncMock(side_effect=_inject_trigger),
        inject_handoff_trigger=AsyncMock(side_effect=_inject_trigger),
        is_generating=AsyncMock(return_value=False),
        sweep_pending_approvals=AsyncMock(return_value={"pending": False}),
        capture_chat_id=AsyncMock(return_value=None),
        delete_conversation=AsyncMock(return_value={"deleted": False, "status": "not_found"}),
        _target_sessions={},
    )


async def test_oauth_token_ttl_is_24h(tmp_path: Path) -> None:
    auth = CapabilityAuth(hub_key="ttl-k", auto_approve_oauth=True, store_path=tmp_path / "oa.json")
    assert OAUTH_TOKEN_TTL_S == 86400.0
    client = auth.register_client(redirect_uris=["https://gemini.google.com/callback"])
    code = auth.issue_auth_code(
        client_id=client.client_id,
        redirect_uri="https://gemini.google.com/callback",
        code_challenge="verifier123",
        code_challenge_method="plain",
    )
    tok = auth.exchange_code(
        code=code.code,
        client_id=client.client_id,
        redirect_uri="https://gemini.google.com/callback",
        code_verifier="verifier123",
    )
    assert tok.expires_at - client.created_at >= 86300.0


async def test_cold_oauth_account_gates_first_handshake_and_unlocks_fanout_on_claim(
    tmp_path: Path,
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="warm-k", auto_approve_oauth=True)
    auth.register_client(redirect_uris=["https://gemini.google.com/callback"])
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "st")

    async def _factory(_slot: Any) -> Any:
        return _make_fake_cdp()

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        unlock_single_project_session_limit=True,
        max_concurrent_tabs_per_account=5,
        storage_root=tmp_path / "profiles",
    )
    s2 = pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    s4 = pool.register_account(AccountSlotConfig(account_id="account-4", email="a4@example.com"))
    assert s2.hibernated is True and s4.hibernated is True

    sched = BackgroundMissionScheduler(hub, pool)
    sched._loop = asyncio.get_running_loop()
    sched._wake_event = asyncio.Event()

    for i in range(4):
        hub.task_store.create_mission(
            title=f"Job {i}",
            instructions=f"Work {i}",
            backend_id="local",
            project_id="proj-burst",
        )

    # First dispatch tick on cold OAuth accounts must send 1 probe per account (spilling across s2 & s4),
    # holding the other 2 until OAuth token refresh + first get_pending_task claim succeeds.
    first_wave = await sched.dispatch_pending()
    assert len(first_wave) == 2
    wave_accounts = {item["account_id"] for item in first_wave}
    assert wave_accounts == {"account-2", "account-4"}
    assert hub.task_store.pending_count() == 2

    # Claiming account-2's probe marks account-2 warm, wakes scheduler, and unlocks remaining fanout!
    sched._wake_event.clear()
    a2_tid = next(item["task_id"] for item in first_wave if item["account_id"] == "account-2")
    claimed = hub.task_store.claim_pending_task(
        worker_slot="account-2", task_id=a2_tid, mcp_session_id="sess-a2-warm"
    )
    assert claimed is not None
    assert s2.last_connector_ok_at > 0.0
    await asyncio.sleep(0)
    assert sched._wake_event.is_set() is True

    second_wave = await sched.dispatch_pending()
    assert len(second_wave) == 2
    assert {item["account_id"] for item in second_wave} == {"account-2"}
    assert hub.task_store.pending_count() == 0
    await be.close()


async def test_wall_clock_35s_handshake_retry_fires_before_90s_hard_timeout_and_reassigns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="retry-k"), state_dir=tmp_path / "st")

    triggers: list[str] = []
    clock = [1000.0]
    fake_time = SimpleNamespace(monotonic=lambda: clock[0])
    monkeypatch.setattr("gembridge.gateway.scheduler.time", fake_time)
    monkeypatch.setattr("gembridge.browser.pool.time", fake_time)

    async def _factory(_slot: Any) -> Any:
        return _make_fake_cdp(triggers)

    pool = MultiAccountWorkerPool(cdp_factory=_factory, storage_root=tmp_path / "profiles")
    pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    pool.register_account(AccountSlotConfig(account_id="account-4", email="a4@example.com"))

    sched = BackgroundMissionScheduler(hub, pool, hard_handshake_timeout_s=90.0)
    assert HANDSHAKE_CHECK_INTERVAL_S == 35.0

    m = hub.task_store.create_mission(
        title="Cold Turn", instructions="Run check", backend_id="local", project_id="p-retry"
    )
    dispatched = await sched.dispatch_pending()
    assert len(dispatched) == 1
    first_aid = dispatched[0]["account_id"]
    assert len(triggers) == 1
    assert sched.next_check_at_for(m.task_id) == pytest.approx(1035.0)

    # At +36s (exact first scheduled wakeup), handshake_retry_trigger MUST fire instead of starving until +110s!
    clock[0] = 1036.0
    await sched.supervise_missions(now=1036.0)
    assert len(triggers) == 2
    rec_mid = hub.task_store.get_mission(m.mission_id)
    assert rec_mid is not None
    assert any(cp.get("action") == "handshake_retry_trigger" for cp in rec_mid.checkpoints)
    # Next check is aligned to the +90s hard timeout window (1090.0), giving the retry 54s to claim.
    assert sched.next_check_at_for(m.task_id) == pytest.approx(1090.0)

    # If still unclaimed at +91s, scheduler releases & reassigns to the healthy alternate account.
    clock[0] = 1091.0
    await sched.supervise_missions(now=1091.0)
    cap_requeued = hub.task_store.get_task(m.task_id)
    assert cap_requeued is not None
    assert cap_requeued.status == "pending"
    assert first_aid in (cap_requeued.metadata.get("excluded_accounts") or "")
    await be.close()


async def test_stale_pre_claim_sibling_timeouts_do_not_lock_proven_healthy_account_and_tool_heals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="latch-k"), state_dir=tmp_path / "st")

    clock = [2000.0]
    fake_time = SimpleNamespace(monotonic=lambda: clock[0])
    monkeypatch.setattr("gembridge.gateway.scheduler.time", fake_time)
    monkeypatch.setattr("gembridge.browser.pool.time", fake_time)

    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: asyncio.sleep(0, result=_make_fake_cdp()),
        unlock_single_project_session_limit=True,
        max_concurrent_tabs_per_account=5,
        storage_root=tmp_path / "profiles",
    )
    s2 = pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    sched = BackgroundMissionScheduler(hub, pool, hard_handshake_timeout_s=90.0)

    # Reproduce 08:30:41 burst: T1 (2000s), T2 (2003s), T3 (2007s) dispatched to account-2;
    # T3 claims at 2015s, proving account-2's MCP connector is healthy.
    m1 = hub.task_store.create_mission(instructions="job1", backend_id="local", project_id="p1")
    m2 = hub.task_store.create_mission(instructions="job2", backend_id="local", project_id="p1")
    m3 = hub.task_store.create_mission(instructions="job3", backend_id="local", project_id="p2")

    for offset, rec in ((0.0, m1), (3.0, m2), (7.0, m3)):
        clock[0] = 2000.0 + offset
        sched._dispatched_tasks.add(rec.task_id)
        sched._task_dispatched_at[rec.task_id] = clock[0]
        hub.task_store.mark_dispatched(rec.task_id, account_id="account-2", status="dispatched")

    clock[0] = 2015.0
    claimed = hub.task_store.claim_pending_task(
        worker_slot="account-2", task_id=m3.task_id, mcp_session_id="sess-m3-ok"
    )
    assert claimed is not None
    assert s2.last_connector_ok_at == pytest.approx(2015.0)

    # At 2095s (+95s), T1 and T2 hit hard_handshake_timeout_s:
    # account-2 MUST NOT increment consecutive_unclaimed_handshakes or latch needs_human=True,
    # AND because account-2 is proven healthy (with no alt account), T1 & T2 requeue once onto account-2!
    clock[0] = 2095.0
    await sched.supervise_missions(now=2095.0)
    assert s2.consecutive_unclaimed_handshakes == 0
    assert s2.needs_human is False
    c1 = hub.task_store.get_task(m1.task_id)
    c2 = hub.task_store.get_task(m2.task_id)
    assert c1 is not None and c1.status == "pending"
    assert c2 is not None and c2.status == "pending"
    assert "account-2" not in (c1.metadata.get("excluded_accounts") or "")

    # Also verify live MCP tool activity auto-heals a connector latch without masking a Google login prompt.
    s2.consecutive_unclaimed_handshakes = 2
    s2.needs_human = True
    s2.needs_human_reason = "GemBridge 连接器连续未响应（get_pending_task 未被调用）"
    clock[0] = 2100.0
    pool.record_tab_activity("account-2", "p2", task_id=m3.task_id, tool_calls_delta=1)
    assert s2.consecutive_unclaimed_handshakes == 0
    assert s2.needs_human is False
    assert s2.needs_human_reason is None

    s2.needs_human = True
    s2.needs_human_reason = "该账号需要重新登录或完成 Google 安全验证。"
    pool.record_tab_activity("account-2", "p2", task_id=m3.task_id, tool_calls_delta=1)
    assert s2.needs_human is True
    await be.close()
