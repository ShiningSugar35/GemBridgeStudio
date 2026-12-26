from __future__ import annotations

import asyncio
import time
from pathlib import Path

from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.core.models import AccountSlotConfig
from gembridge.gateway.tools import TaskRuntimeStore
from gembridge.integrations.antigravity import (
    _build_plugin_rules_md,
    _build_plugin_skill_md,
)


async def test_wait_for_tasks_waits_for_all_targets_and_ignores_unrelated_events() -> None:
    store = TaskRuntimeStore(None)
    m1 = store.create_mission(instructions="t1", backend_id="local")
    m2 = store.create_mission(instructions="t2", backend_id="local")
    other = store.create_mission(instructions="unrelated", backend_id="local")

    async def driver() -> None:
        await asyncio.sleep(0.05)
        store.complete_task(m1.task_id, status="completed", summary="done-1")
        await asyncio.sleep(0.05)
        # Unrelated task completion broadcasts ev.set to every waiter: must NOT end our wait.
        store.complete_task(other.task_id, status="completed", summary="unrelated-done")
        await asyncio.sleep(0.2)
        store.complete_task(m2.task_id, status="completed", summary="done-2")

    bg = asyncio.create_task(driver())
    t0 = time.monotonic()
    out = await store.wait_for_tasks([m1.task_id, m2.task_id], timeout_s=3.0)
    elapsed = time.monotonic() - t0
    await bg

    assert out["all_done"] is True and out["timed_out"] is False
    assert elapsed >= 0.2, f"returned too early at {elapsed:.3f}s before t2 completed"
    statuses = {t["task_id"]: t["status"] for t in out["tasks"]}
    assert statuses == {m1.task_id: "completed", m2.task_id: "completed"}
    assert all(t["receipt"] is not None for t in out["tasks"])
    assert store._waiters == []


async def test_wait_for_tasks_registration_precedes_check_no_lost_signal() -> None:
    """Simulate task completing between check and wait with a stale pre-check snapshot."""
    store = TaskRuntimeStore(None)
    m = store.create_mission(instructions="race", backend_id="local")
    orig_summarize = store._summarize_wait_ids
    injected = False

    def stale_snapshot(ids: list[str]) -> dict:
        nonlocal injected
        pre = orig_summarize(ids)
        if not injected:
            injected = True
            # If (loop, ev) was NOT already in _waiters (old code), nobody gets notified here.
            store.complete_task(m.task_id, status="completed", summary="raced-done")
        return pre

    store._summarize_wait_ids = stale_snapshot  # type: ignore[method-assign]
    t0 = time.monotonic()
    out = await store.wait_for_tasks([m.task_id], timeout_s=2.0)
    elapsed = time.monotonic() - t0

    assert injected is True
    assert elapsed < 0.5, f"lost wakeup forced full timeout sleep ({elapsed:.3f}s)"
    assert out["all_done"] is True and out["timed_out"] is False
    assert out["tasks"][0]["status"] == "completed"
    assert store._waiters == []


async def test_wait_for_tasks_zero_timeout_and_removal_after_timeout() -> None:
    store = TaskRuntimeStore(None)
    m = store.create_mission(instructions="never", backend_id="local")
    t0 = time.monotonic()
    out = await store.wait_for_tasks([m.task_id], timeout_s=0)
    assert time.monotonic() - t0 < 0.2
    assert out["all_done"] is False and out["timed_out"] is True
    assert store._waiters == []

    # Partial resolution before deadline -> timed_out True, still returns status snapshot.
    t1 = time.monotonic()
    out2 = await store.wait_for_tasks([m.task_id], timeout_s=0.2)
    assert 0.15 <= time.monotonic() - t1 < 1.5
    assert out2["all_done"] is False and out2["timed_out"] is True
    assert store._waiters == []


def test_pool_storage_root_isolates_default_profile_dirs(tmp_path: Path) -> None:
    root = tmp_path / "isolated_browser_root"
    pool = MultiAccountWorkerPool(storage_root=root)
    slot = pool.register_account(AccountSlotConfig(account_id="iso-acct", label="iso"))
    assert slot.profile_dir == root / "profiles" / "iso-acct"
    assert slot.profile_dir.is_dir()


def test_plugin_rules_and_skill_recommend_acceptance_and_scope() -> None:
    for doc in (_build_plugin_rules_md(), _build_plugin_skill_md()):
        assert "acceptance_command" in doc and "scope_paths" in doc
