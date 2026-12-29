"""Regression tests for M19: tab slot leak cleanup, zombie-tab eviction, and capacity deferral."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from gembridge.backends import LocalBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool
from gembridge.core import AccountSlotConfig, TaskCapsule, WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub


def _make_tab_cdp(*, fail_is_generating: bool = False) -> CDPClient:
    tab_seq = 0
    targets: dict[str, dict[str, Any]] = {
        "tab-root": {"targetId": "tab-root", "type": "page", "url": "https://gemini.google.com/app"}
    }

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        nonlocal tab_seq
        p = params or {}
        if method == "Browser.getVersion":
            return {"product": "Chrome/137.0"}
        if method == "Target.getTargets":
            return {"targetInfos": list(targets.values())}
        if method == "Target.createTarget":
            tab_seq += 1
            tid = f"tab-{tab_seq}"
            targets[tid] = {
                "targetId": tid,
                "type": "page",
                "url": str(p.get("url") or "https://gemini.google.com/app"),
            }
            return {"targetId": tid}
        if method == "Target.attachToTarget":
            return {"sessionId": f"sid-{p['targetId']}"}
        if method == "Target.closeTarget":
            targets.pop(str(p.get("targetId") or ""), None)
            return {}
        if method == "Runtime.evaluate":
            expr = str(p.get("expression") or "")
            if fail_is_generating and "data-generating" in expr:
                raise RuntimeError("transient CDP evaluate failure during close")
            if "data-model-option" in expr:
                return {"result": {"value": {"models": [{"label": "Carbon"}]}}}
            if "accounts.google.com" in expr or "data-generating" in expr:
                return {"result": {"value": False}}
            if "String(location.href" in expr:
                return {"result": {"value": "https://gemini.google.com/app/abcdef0123456789"}}
            return {"result": {"value": True}}
        return {}

    return CDPClient("ws://127.0.0.1:9322/devtools/browser", command_handler=handler)


async def test_close_task_tab_pops_slot_even_on_transient_cdp_error(tmp_path: Path) -> None:
    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: _async_val(_make_tab_cdp(fail_is_generating=True)),
        storage_root=tmp_path / "browsers",
    )
    pool.register_account(AccountSlotConfig(account_id="account-3", profile_dir=str(tmp_path / "p3")))
    pool.set_session_limit_policy(unlocked=True, max_tabs=5)

    tab = await pool.ensure_project_tab("account-3", "qqbot", task_id="T_1")
    assert tab.tab_key in pool.slots["account-3"].tabs

    closed = await pool.close_task_tab("account-3", "qqbot", "T_1")
    assert closed is True
    assert pool.slots["account-3"].tabs == {}


async def test_ensure_project_tab_evicts_idle_tabs_instead_of_raising_max_tabs(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    cdp = _make_tab_cdp()
    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: _async_val(cdp),
        storage_root=tmp_path / "browsers",
    )
    pool.register_account(AccountSlotConfig(account_id="account-3", profile_dir=str(tmp_path / "p3")))
    pool.set_session_limit_policy(unlocked=True, max_tabs=5)
    sched = BackgroundMissionScheduler(hub, pool)
    assert pool.running_task_provider is not None

    # Create 2 active tasks + 3 completed/orphan tabs filling slot.tabs to 5
    active_ids: list[str] = []
    for idx in range(5):
        rec = hub.task_store.create_mission(
            title=f"job-{idx}",
            instructions="noop",
            backend_id="local",
            project_id=f"proj-{idx}",
        )
        hub.task_store.mark_dispatched(rec.task_id, account_id="account-3", status="running")
        await pool.ensure_project_tab("account-3", f"proj-{idx}", task_id=rec.task_id)
        if idx < 2:
            active_ids.append(rec.task_id)
        else:
            # Complete task directly without closing tab to simulate leaked slot.tabs entry
            cap = hub.task_store.get_task(rec.task_id)
            assert cap is not None
            cap.status = "completed"

    assert len(pool.slots["account-3"].tabs) == 5

    # 6th task must automatically evict an idle completed tab and succeed (never fail the task!)
    m6 = hub.task_store.create_mission(
        title="job-6",
        instructions="new work",
        backend_id="local",
        project_id="proj-6",
    )
    dispatched = await sched.dispatch_pending()
    assert any(d["task_id"] == m6.task_id and d["status"] == "dispatched" for d in dispatched)
    cap6 = hub.task_store.get_task(m6.task_id)
    assert cap6 is not None and cap6.status == "dispatched"
    assert len(pool.slots["account-3"].tabs) <= 5
    for aid in active_ids:
        assert any(t.task_id == aid for t in pool.slots["account-3"].tabs.values())

    await be.close()


async def test_scheduler_defers_instead_of_failing_when_all_5_tabs_truly_busy(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    cdp = _make_tab_cdp()
    pool = MultiAccountWorkerPool(
        cdp_factory=lambda _s: _async_val(cdp),
        storage_root=tmp_path / "browsers",
    )
    pool.register_account(AccountSlotConfig(account_id="account-3", profile_dir=str(tmp_path / "p3")))
    pool.set_session_limit_policy(unlocked=True, max_tabs=2)
    sched = BackgroundMissionScheduler(hub, pool)

    # Occupy 2 live tabs on account-3, plus simulate transient mismatch where task_counts lags
    for idx in range(2):
        rec = hub.task_store.create_mission(
            title=f"busy-{idx}",
            instructions="work",
            backend_id="local",
            project_id=f"p-{idx}",
        )
        hub.task_store.mark_dispatched(rec.task_id, account_id="account-3", status="running")
        await pool.ensure_project_tab("account-3", f"p-{idx}", task_id=rec.task_id)

    extra = TaskCapsule(
        task_id="T_defer1",
        project_id="p-extra",
        instructions="wait for slot",
        backend_id="local",
    )
    hub.task_store.enqueue_task(extra)
    # Force dispatch attempt past counts check by temporarily raising max_tabs only during planning
    orig_ensure = pool.ensure_project_tab

    async def _busy_ensure(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Account 'account-3' reached max_concurrent_tabs_per_account=2")

    pool.max_concurrent_tabs_per_account = 5
    pool.ensure_project_tab = _busy_ensure  # type: ignore[method-assign]
    try:
        res = await sched.dispatch_pending()
    finally:
        pool.ensure_project_tab = orig_ensure  # type: ignore[method-assign]

    assert res and res[0]["status"] == "deferred"
    # Task must remain pending in queue — NEVER burned as failed!
    still_pending = hub.task_store.get_task("T_defer1")
    assert still_pending is not None and still_pending.status == "pending"

    await be.close()


async def _async_val(val: Any) -> Any:
    return val
