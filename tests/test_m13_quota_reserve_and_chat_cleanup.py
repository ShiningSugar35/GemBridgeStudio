"""Tests for Gemini /usage parsing, per-account quota reserve, and Task chat cleanup."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from gembridge.backends import LocalBackend
from gembridge.browser import (
    CDPClient,
    MultiAccountWorkerPool,
    extract_gemini_chat_id,
    is_valid_gemini_chat_id,
)
from gembridge.browser.usage import UsageSnapshot, build_usage_snapshot, usage_used_percent
from gembridge.browser.usage_ops import (
    USAGE_STALE_MAX_S,
    account_usage_needs_refresh,
    availability_status,
    plan_balanced_fanout,
    slot_is_usable,
    slot_quota_block_reason,
    usage_ratio,
)
from gembridge.core import AccountSlotConfig, TaskCapsule, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub, TaskRuntimeStore
from gembridge.ui import ConfigStore, build_full_app


def test_usage_parsing_strips_icon_noise_and_keeps_reset_note() -> None:
    live_sample = (
        "Usage limits\nULTRA\nUpdated just now\n\n"
        "Current usage\ninfo\n0% used\nResets at 6:24 AM\n"
        "Weekly limit\nResets Jan 4 at 1:24 AM\n0% used"
    )
    snap = build_usage_snapshot(live_sample, now=1000.0)
    assert snap.ok is True
    assert snap.fetched_at == 1000.0
    assert snap.current_usage is not None
    assert "info" not in snap.current_usage.lower()
    assert usage_used_percent(snap.current_usage) == 0.0
    assert "Resets at 6:24 AM" in snap.current_usage
    assert snap.weekly_limit is not None
    assert usage_used_percent(snap.weekly_limit) == 0.0
    assert "Resets Jan 4" in snap.weekly_limit


def test_quota_reserve_fail_closed_and_routing(tmp_path: Path) -> None:
    now_ts = time.time()
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser")
    a = pool.register_account(AccountSlotConfig(account_id="acct_a", reserve_percent=20))
    b = pool.register_account(AccountSlotConfig(account_id="acct_b", reserve_percent=0))
    c = pool.register_account(AccountSlotConfig(account_id="acct_c", reserve_percent=30))

    # Reserve enabled + missing usage -> fail-closed!
    assert slot_is_usable(a, now_ts=now_ts) is False
    assert "unavailable" in (slot_quota_block_reason(a, now_ts=now_ts) or "")
    # No reserve + missing usage -> legacy allowed!
    assert slot_is_usable(b, now_ts=now_ts) is True

    # Stale usage -> fail-closed!
    a.usage = build_usage_snapshot(
        "Current usage\n10% used\nWeekly limit\n10% used",
        now=now_ts - USAGE_STALE_MAX_S - 30.0,
    )
    assert slot_is_usable(a, now_ts=now_ts) is False
    assert "stale" in (slot_quota_block_reason(a, now_ts=now_ts) or "")
    assert account_usage_needs_refresh(a, now_ts=now_ts) is True

    # Current usage hits cap (80% >= 100-20) -> blocked!
    a.usage = build_usage_snapshot("Current usage\n80% used\nWeekly limit\n10% used", now=now_ts)
    assert slot_is_usable(a, now_ts=now_ts) is False
    assert "current usage 80%" in (slot_quota_block_reason(a, now_ts=now_ts) or "")

    # Weekly limit hits cap (70% >= 100-30) -> blocked!
    c.usage = build_usage_snapshot("Current usage\n5% used\nWeekly limit\n70% used", now=now_ts)
    assert slot_is_usable(c, now_ts=now_ts) is False
    assert "weekly limit 70%" in (slot_quota_block_reason(c, now_ts=now_ts) or "")

    # Usage ratio considers BOTH current and weekly (max wins)
    c.usage = build_usage_snapshot("Current usage\n5% used\nWeekly limit\n65% used", now=now_ts)
    assert usage_ratio(c) == 0.65
    assert slot_is_usable(c, now_ts=now_ts) is True

    # Balanced fanout skips blocked acct_a and prefers lower-usage acct_b over acct_c
    b.usage = build_usage_snapshot("Current usage\n10% used\nWeekly limit\n10% used", now=now_ts)
    tasks = [TaskCapsule(task_id="t1", project_id="p", instructions="x")]
    assigned = plan_balanced_fanout(pool, "p", tasks, use_git_worktrees=False)
    assert assigned[0].account_id == "acct_b"

    # When every enabled account is blocked by reserve/exhaustion -> availability_status False
    b.usage = build_usage_snapshot("Current usage\n100% used\nWeekly limit\n10% used", now=now_ts)
    c.usage = build_usage_snapshot("Current usage\n5% used\nWeekly limit\n75% used", now=now_ts)
    ok, reason = availability_status(pool, now_ts=now_ts)
    assert ok is False
    assert "quota reserve" in reason or "exhausted" in reason


def test_chat_id_validation_and_whitelist_registry(tmp_path: Path) -> None:
    assert extract_gemini_chat_id("https://gemini.google.com/app/ae6b7fdd1f9137f6") == "ae6b7fdd1f9137f6"
    assert extract_gemini_chat_id("https://gemini.google.com/u/1/app/abc123XYZ_99?foo=bar") == "abc123XYZ_99"
    assert extract_gemini_chat_id("https://gemini.google.com/app") is None
    assert extract_gemini_chat_id("https://evil.example/app/ae6b7fdd1f9137f6") is None
    assert is_valid_gemini_chat_id("ae6b7fdd1f9137f6") is True
    assert is_valid_gemini_chat_id("../bad") is False
    assert is_valid_gemini_chat_id("a") is False

    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    mission = store.create_mission(instructions="hi", backend_id="local")
    assert store.record_task_chat("acct_1", mission.task_id, "chat1111aaaa") is True
    assert store.record_task_chat("acct_1", mission.task_id, "chat1111aaaa") is False
    # Running task chat MUST NOT be eligible for deletion!
    store.mark_dispatched(mission.task_id, account_id="acct_1", status="running")
    assert store.list_recorded_chats("acct_1", only_terminal=True) == []
    assert store.list_recorded_chats("acct_1", only_terminal=False) == ["chat1111aaaa"]

    # After completion -> eligible, persists across reload, idempotent after mark_chat_deleted
    store.complete_task(mission.task_id, status="completed", summary="ok")
    assert store.list_recorded_chats("acct_1") == ["chat1111aaaa"]
    reloaded = TaskRuntimeStore(state_dir=tmp_path / "state")
    assert reloaded.list_recorded_chats("acct_1") == ["chat1111aaaa"]
    reloaded.mark_chat_deleted("acct_1", "chat1111aaaa")
    assert reloaded.list_recorded_chats("acct_1") == []


async def test_pool_delete_recorded_chats_and_api_routes(tmp_path: Path) -> None:
    deleted_calls: list[str] = []

    class _FakeCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:1/ws")

        async def ensure_page_session(self, target_id: str | None = None) -> str | None:
            return "sid-fake"

        async def wait_for_page_ready(self, *, session_id: str | None = None, timeout_s: float = 12.0) -> bool:
            return True

        async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
            return "worker@example.com"

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            return False

        async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
            return {
                "ok": True,
                "text": "Current usage\ninfo\n15% used\nResets at 6:00 AM\nWeekly limit\n25% used",
            }

        async def delete_conversation(self, chat_id: str, *, session_id: str | None = None) -> dict[str, Any]:
            deleted_calls.append(chat_id)
            if chat_id == "chat_missing1":
                return {"deleted": False, "status": "not_found", "chat_id": chat_id}
            return {"deleted": True, "status": "deleted", "chat_id": chat_id}

    root = tmp_path / "ws"
    root.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(root), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be},
        default_backend_id="local",
        auth=CapabilityAuth(hub_key="hub-test-key"),
        state_dir=tmp_path / "state",
    )
    cfg_store = ConfigStore(tmp_path / "state")
    cfg = cfg_store.load()
    cfg.hub_key = "hub-test-key"
    cfg.accounts = [AccountSlotConfig(account_id="acct_3", label="A3", reserve_percent=0)]
    cfg_store.save(cfg)

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser")
    slot = pool.register_account(cfg.accounts[0])
    slot.cdp_client = _FakeCDP()
    slot.hibernated = False
    slot.usage = UsageSnapshot(
        current_usage="15% used",
        weekly_limit="25% used",
        fetched_at=time.time(),
        ok=True,
    )

    app = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=pool,
        enable_scheduler=False,
    )
    with TestClient(app, base_url="http://127.0.0.1:18765", client=("127.0.0.1", 50000)) as client:
        # Toggle auto_delete_task_chats
        r = client.post("/api/config/task-cleanup", json={"auto_delete_task_chats": True})
        assert r.status_code == 200 and r.json()["auto_delete_task_chats"] is True
        assert pool.auto_delete_task_chats is True

        # Configure reserve_percent=20 (cap 80%) -> 15% / 25% allowed!
        r2 = client.post("/api/accounts/acct_3/quota-reserve", json={"reserve_percent": 20})
        assert r2.status_code == 200
        assert r2.json()["max_used_percent"] == 80
        assert r2.json()["quota_blocked"] is False

        # Raise reserve_percent=80 (cap 20%) -> weekly 25% >= 20% blocks!
        r_blk = client.post("/api/accounts/acct_3/quota-reserve", json={"reserve_percent": 80})
        assert r_blk.status_code == 200 and r_blk.json()["quota_blocked"] is True
        # Restore to 20%
        client.post("/api/accounts/acct_3/quota-reserve", json={"reserve_percent": 20})

        # Record 2 terminal chats + 1 invalid ID rejected
        m = hub.task_store.create_mission(instructions="done", backend_id="local")
        hub.task_store.record_task_chat("acct_3", m.task_id, "chat_delete_1")
        hub.task_store.record_task_chat("acct_3", m.task_id, "chat_missing1")
        hub.task_store.complete_task(m.task_id, status="completed", summary="ok")

        accts = client.get("/api/accounts").json()
        assert accts[0]["pending_cleanup_chats"] == 2
        assert accts[0]["reserve_percent"] == 20

        # Cleanup endpoint deletes ONLY whitelisted IDs
        r3 = client.post("/api/accounts/acct_3/cleanup-task-chats", json={})
        assert r3.status_code == 200
        assert r3.json()["deleted"] == ["chat_delete_1"]
        assert r3.json()["not_found"] == ["chat_missing1"]
        assert deleted_calls == ["chat_delete_1", "chat_missing1"]
        assert hub.task_store.list_recorded_chats("acct_3") == []


async def test_model_discovery_prefers_model_name_over_description_line() -> None:
    captured: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured.append(str((params or {}).get("expression") or ""))
            return {"result": {"value": {"models": [{"label": "Neon"}]}}}
        return {}

    cdp = CDPClient("ws://127.0.0.1:1/ws", command_handler=handler)
    await cdp.discover_account_models()
    assert "MODEL_NAME_RE" in captured[-1]


async def test_split_5h_weekly_reserve_and_drain_vs_hard_stop(tmp_path: Path) -> None:
    from gembridge.browser.pool import RalphLoopSupervisor
    from gembridge.browser.usage_ops import slot_reserve_limits
    from gembridge.gateway.scheduler import BackgroundMissionScheduler

    now_ts = time.time()
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser")
    # Only weekly reserve = 20% (5h reserve = 0%): high 5h usage (95%) still allowed if weekly low!
    a_wk = pool.register_account(
        AccountSlotConfig(
            account_id="acct_wk",
            current_reserve_percent=0,
            weekly_reserve_percent=20,
            quota_action="drain",
        )
    )
    assert slot_reserve_limits(a_wk) == (0, 20)
    a_wk.usage = build_usage_snapshot("Current usage\n95% used\nWeekly limit\n30% used", now=now_ts)
    assert slot_is_usable(a_wk, now_ts=now_ts) is True
    a_wk.usage = build_usage_snapshot("Current usage\n10% used\nWeekly limit\n80% used", now=now_ts)
    assert slot_is_usable(a_wk, now_ts=now_ts) is False
    assert "weekly limit 80%" in (slot_quota_block_reason(a_wk, now_ts=now_ts) or "")

    # Only 5h reserve = 25% (weekly = 0%): high weekly usage (95%) allowed while 5h low!
    a_5h = pool.register_account(
        AccountSlotConfig(
            account_id="acct_5h",
            current_reserve_percent=25,
            weekly_reserve_percent=0,
            quota_action="hard_stop",
        )
    )
    assert slot_reserve_limits(a_5h) == (25, 0)
    a_5h.usage = build_usage_snapshot("Current usage\n50% used\nWeekly limit\n95% used", now=now_ts)
    assert slot_is_usable(a_5h, now_ts=now_ts) is True
    a_5h.usage = build_usage_snapshot("Current usage\n75% used\nWeekly limit\n10% used", now=now_ts)
    assert slot_is_usable(a_5h, now_ts=now_ts) is False
    assert "5h reserve 25%" in (slot_quota_block_reason(a_5h, now_ts=now_ts) or "")

    # Drain mode on RalphLoopSupervisor: transfers to healthy alt when available, else pauses!
    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    m1 = store.create_mission(instructions="drain transfer", backend_id="local")
    store.mark_dispatched(m1.task_id, account_id="acct_wk", status="running")
    sup = RalphLoopSupervisor(store, worker_pool=pool, dispatch_grace_s=0.0, min_continue_cooldown_s=0.0)

    class _IdleCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:1/ws")

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            return False

        async def is_generating(self, *, session_id: str | None = None) -> bool:
            return False

    r_transfer = await sup.step_mission(
        m1.mission_id,
        _IdleCDP(),
        account_id="acct_wk",
        block_same_account_continuation=True,
        has_alternative_account=True,
        quota_block_reason="weekly limit 80% >= cap 80%",
    )
    cap1 = store.get_task(m1.task_id)
    assert r_transfer.status == "queued"
    assert cap1 is not None and cap1.status == "pending" and cap1.account_id is None
    assert r_transfer.checkpoints[-1]["action"] == "quota_reserve_handoff_queued"

    m2 = store.create_mission(instructions="drain pause", backend_id="local")
    store.mark_dispatched(m2.task_id, account_id="acct_wk", status="running")
    r_pause = await sup.step_mission(
        m2.mission_id,
        _IdleCDP(),
        account_id="acct_wk",
        block_same_account_continuation=True,
        has_alternative_account=False,
        quota_block_reason="weekly limit 80% >= cap 80%",
    )
    cap2 = store.get_task(m2.task_id)
    assert r_pause.status == "paused"
    assert cap2 is not None and cap2.status == "paused"
    assert r_pause.checkpoints[-1]["action"] == "quota_reserve_drained"

    # hard_stop mode in scheduler pauses running task immediately!
    root = tmp_path / "ws"
    root.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(root), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be},
        default_backend_id="local",
        auth=CapabilityAuth(hub_key="k"),
        state_dir=tmp_path / "state_hs",
    )
    m3 = hub.task_store.create_mission(instructions="hard stop me", backend_id="local")
    hub.task_store.mark_dispatched(m3.task_id, account_id="acct_5h", status="running")
    sched = BackgroundMissionScheduler(hub, pool)
    stopped = await sched._enforce_hard_stop_quotas()
    assert stopped == [m3.task_id]
    cap3 = hub.task_store.get_task(m3.task_id)
    assert cap3 is not None and cap3.status == "paused"
    assert "hard_stop" in cap3.metadata.get("pause_reason", "") or "hard_stop" in str(hub.task_store.get_mission(m3.mission_id))
