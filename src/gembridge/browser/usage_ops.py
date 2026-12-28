"""Usage-aware account selection, refresh orchestration, and concurrency capacity checks."""

from __future__ import annotations

import contextlib
import time
from typing import Any

from gembridge.browser.pool import FanoutAssignment, MultiAccountWorkerPool, WorkerSlotState
from gembridge.browser.usage import (
    UsageSnapshot,
    build_usage_snapshot,
    is_usage_exhausted,
    usage_used_percent,
)
from gembridge.core.models import TaskCapsule

USAGE_REFRESH_INTERVAL_S = 300.0
USAGE_STALE_MAX_S = 600.0


def slot_reserve_limits(slot: WorkerSlotState) -> tuple[int, int]:
    """Return effective (5h current_reserve_percent, weekly_reserve_percent) for slot."""
    cur_raw = max(0, min(99, int(getattr(slot.config, "current_reserve_percent", 0) or 0)))
    wk_raw = max(0, min(99, int(getattr(slot.config, "weekly_reserve_percent", 0) or 0)))
    if cur_raw > 0 or wk_raw > 0:
        return cur_raw, wk_raw
    legacy = max(0, min(99, int(getattr(slot.config, "reserve_percent", 0) or 0)))
    return (legacy, legacy) if legacy > 0 else (0, 0)


def slot_reserve_percent(slot: WorkerSlotState) -> int:
    """Return max active reserve floor across 5h and weekly limits (0 = disabled)."""
    cur_r, wk_r = slot_reserve_limits(slot)
    return max(cur_r, wk_r)


def slot_quota_action(slot: WorkerSlotState) -> str:
    """Return configured reserve-breach policy ('drain' default or 'hard_stop')."""
    raw = str(getattr(slot.config, "quota_action", "drain") or "drain").strip().lower()
    return "hard_stop" if raw == "hard_stop" else "drain"


def slot_quota_block_reason(
    slot: WorkerSlotState,
    *,
    now_ts: float | None = None,
    stale_max_s: float = USAGE_STALE_MAX_S,
) -> str | None:
    """Return a non-empty reason string when exhaustion or 5h/weekly reserve blocks dispatch."""
    cur_res, wk_res = slot_reserve_limits(slot)
    usage = slot.usage
    if usage is not None:
        if is_usage_exhausted(usage.current_usage):
            return "current usage exhausted (100%)"
        if is_usage_exhausted(usage.weekly_limit):
            return "weekly limit exhausted (100%)"
    if cur_res <= 0 and wk_res <= 0:
        return None

    active_tag = f"5h {cur_res}%" if (cur_res > 0 and wk_res <= 0) else (
        f"weekly {wk_res}%" if (wk_res > 0 and cur_res <= 0) else f"5h {cur_res}% / weekly {wk_res}%"
    )
    # Fail-closed when reserve protection is enabled!
    if usage is None or not usage.ok or usage.fetched_at is None:
        detail = f": {usage.error}" if (usage is not None and usage.error) else ""
        return f"reserve ({active_tag}) active, usage unavailable{detail}"
    current_ts = float(now_ts) if now_ts is not None else time.time()
    age_s = current_ts - float(usage.fetched_at)
    if age_s > max(60.0, float(stale_max_s)):
        return f"reserve ({active_tag}) active, usage data stale ({int(age_s)}s old)"

    if cur_res > 0:
        cur_pct = usage_used_percent(usage.current_usage)
        if cur_pct is None:
            return f"reserve (5h {cur_res}%) active, current usage percent unreadable"
        cur_cap = 100.0 - float(cur_res)
        if cur_pct >= cur_cap:
            return f"current usage {cur_pct:.0f}% >= cap {cur_cap:.0f}% (5h reserve {cur_res}%)"

    if wk_res > 0:
        wk_pct = usage_used_percent(usage.weekly_limit)
        if wk_pct is None:
            return f"reserve (weekly {wk_res}%) active, weekly limit percent unreadable"
        wk_cap = 100.0 - float(wk_res)
        if wk_pct >= wk_cap:
            return f"weekly limit {wk_pct:.0f}% >= cap {wk_cap:.0f}% (weekly reserve {wk_res}%)"
    return None


def account_usage_needs_refresh(
    slot: WorkerSlotState,
    *,
    max_age_s: float = USAGE_REFRESH_INTERVAL_S,
    now_ts: float | None = None,
) -> bool:
    """Return True when cached usage is missing, errored, or older than max_age_s."""
    usage = slot.usage
    if usage is None or not usage.ok or usage.fetched_at is None:
        return True
    current_ts = float(now_ts) if now_ts is not None else time.time()
    return (current_ts - float(usage.fetched_at)) >= max(30.0, float(max_age_s))


def slot_is_connected(slot: WorkerSlotState) -> bool:
    """Connected Gemini account = enabled, not paused, and no pending login/verification."""
    return slot.config.enabled and not slot.paused and not slot.needs_human


def slot_is_usable(slot: WorkerSlotState, *, now_ts: float | None = None) -> bool:
    """Dispatch-usable = connected AND not blocked by exhaustion or quota reserve floor."""
    if not slot_is_connected(slot):
        return False
    return slot_quota_block_reason(slot, now_ts=now_ts) is None


def connected_account_count(pool: MultiAccountWorkerPool) -> int:
    """Display statistic: how many Gemini accounts can currently connect (ignores usage)."""
    return sum(1 for s in pool.slots.values() if slot_is_connected(s))


def usable_account_count(pool: MultiAccountWorkerPool) -> int:
    """Workbench / Doctor statistic: connected accounts, intentionally ignoring usage."""
    return connected_account_count(pool)


def availability_status(pool: MultiAccountWorkerPool, *, now_ts: float | None = None) -> tuple[bool, str]:
    enabled = [s for s in pool.slots.values() if s.config.enabled]
    if not enabled:
        # No configured account quota to judge yet: keep legacy queueing behavior.
        return True, ""
    if any(slot_is_usable(s, now_ts=now_ts) for s in enabled):
        return True, ""
    paused = [s for s in enabled if s.paused]
    quota_blocked = [
        (s.config.account_id, slot_quota_block_reason(s, now_ts=now_ts))
        for s in enabled
        if not s.paused and not s.needs_human
    ]
    blocked_reasons = [f"{aid}: {r}" for aid, r in quota_blocked if r]
    if blocked_reasons:
        return False, "all usable Gemini accounts are exhausted or protected by quota reserve (" + "; ".join(blocked_reasons) + ")"
    if len(paused) >= len(enabled):
        return False, "all Gemini accounts are paused or current usage is exhausted (100%)"
    return False, "no usable Gemini account (login or verification required)"


def usage_ratio(slot: WorkerSlotState) -> float:
    if slot.usage is None:
        return 0.0
    cur_pct = usage_used_percent(slot.usage.current_usage)
    wk_pct = usage_used_percent(slot.usage.weekly_limit)
    vals = [p for p in (cur_pct, wk_pct) if p is not None]
    return (max(vals) / 100.0) if vals else 0.0


def plan_balanced_fanout(
    pool: MultiAccountWorkerPool,
    project_id: str,
    tasks: list[TaskCapsule],
    *,
    task_counts: dict[str, int] | None = None,
    active_projects_by_account: dict[str, set[str]] | None = None,
    enforce_capacity: bool = False,
    use_git_worktrees: bool = True,
) -> list[FanoutAssignment]:
    """Assign tasks by lowest (active tasks + usage ratio) while honoring concurrency limits."""
    eligible = [s for s in pool.slots.values() if slot_is_usable(s)]
    if not eligible:
        raise RuntimeError("No usable Gemini account available for dispatch.")
    counts = {
        s.config.account_id: int((task_counts or {}).get(s.config.account_id, 0))
        for s in eligible
    }
    proj_busy: dict[str, set[str]] = {
        s.config.account_id: set((active_projects_by_account or {}).get(s.config.account_id, set()))
        for s in eligible
    }
    max_tabs = pool.max_concurrent_tabs_per_account
    unlocked = pool.unlock_single_project_session_limit

    assignments: list[FanoutAssignment] = []
    for capsule in tasks:
        candidates = eligible
        if enforce_capacity:
            candidates = [
                s
                for s in eligible
                if counts[s.config.account_id] < max_tabs
                and (unlocked or project_id not in proj_busy[s.config.account_id])
            ]
            if not candidates:
                # Leave remaining pending tasks queued until an active slot completes.
                continue
        slot = min(
            candidates,
            key=lambda s: (
                counts[s.config.account_id] + usage_ratio(s),
                counts[s.config.account_id],
                usage_ratio(s),
            ),
        )
        aid = slot.config.account_id
        counts[aid] += 1
        proj_busy[aid].add(project_id)
        branch = (
            f"gembridge/{project_id}/{capsule.task_id}"
            if use_git_worktrees and len(tasks) > 1
            else None
        )
        if not enforce_capacity:
            capsule.account_id = aid
        assignments.append(
            FanoutAssignment(
                task_id=capsule.task_id,
                account_id=aid,
                project_id=project_id,
                worktree_branch=branch,
            )
        )
    return assignments


def _previous_fields(prev: UsageSnapshot | None) -> dict[str, Any]:
    if prev is None:
        return {"current_usage": None, "weekly_limit": None, "fetched_at": None}
    return {
        "current_usage": prev.current_usage,
        "weekly_limit": prev.weekly_limit,
        "fetched_at": prev.fetched_at,
    }


async def refresh_usage(
    pool: MultiAccountWorkerPool,
    account_id: str,
    *,
    wake_if_hibernated: bool = False,
) -> UsageSnapshot:
    """Refresh one account's usage limits silently; optionally wake then re-hibernate."""
    slot = pool.slots.get(account_id)
    if slot is None:
        return UsageSnapshot(error="unknown account")
    previous = slot.usage
    started_tmp = False
    try:
        if slot.cdp_client is None or slot.hibernated:
            if not wake_if_hibernated:
                return previous or UsageSnapshot(error="account browser is hibernated")
            await pool.ensure_started(account_id, visible=False)
            started_tmp = True
        assert slot.cdp_client is not None
        async with slot.ui_lock:
            page_sid = await slot.cdp_client.ensure_page_session()
            await slot.cdp_client.wait_for_page_ready(session_id=page_sid, timeout_s=8.0)
            detected_email = await slot.cdp_client.detect_signed_in_email(session_id=page_sid)
            if detected_email:
                slot.config.email = detected_email
                slot.needs_human = False
            elif await slot.cdp_client.check_needs_human_auth(session_id=page_sid):
                slot.needs_human = True
                slot.usage = UsageSnapshot(
                    **_previous_fields(previous), ok=False, error="login required"
                )
                return slot.usage
            raw = await slot.cdp_client.fetch_usage_limits(session_id=page_sid)
        if isinstance(raw, dict) and raw.get("ok") and raw.get("text"):
            snap = build_usage_snapshot(str(raw["text"]))
            if snap.ok:
                slot.usage = snap
                slot.needs_human = False
                return snap
            slot.usage = UsageSnapshot(**_previous_fields(previous), ok=False, error=snap.error)
            return slot.usage
        reason = str((raw.get("reason") if isinstance(raw, dict) else "") or "")
        if not reason and isinstance(raw, dict):
            reason = (
                "usage page unavailable "
                f"(settings={raw.get('found_settings')}, item={raw.get('found_item')})"
            )
        if reason == "login_required":
            slot.needs_human = True
            reason = "login required"
        slot.usage = UsageSnapshot(**_previous_fields(previous), ok=False, error=reason)
        return slot.usage
    except Exception as exc:  # noqa: BLE001 - usage refresh must never break task dispatch
        slot.usage = UsageSnapshot(**_previous_fields(previous), ok=False, error=str(exc)[:200])
        return slot.usage
    finally:
        slot.last_usage_check = time.monotonic()
        if started_tmp:
            with contextlib.suppress(Exception):
                await pool.hibernate_slot(account_id)


async def refresh_due_usage(
    pool: MultiAccountWorkerPool,
    *,
    interval_s: float = USAGE_REFRESH_INTERVAL_S,
    force: bool = False,
    busy_accounts: set[str] | None = None,
) -> list[str]:
    """Refresh usage only for idle accounts whose browser worker is currently running."""
    now = time.monotonic()
    refreshed: list[str] = []
    for aid, slot in list(pool.slots.items()):
        if busy_accounts and aid in busy_accounts:
            continue
        if slot.paused or slot.cdp_client is None or slot.hibernated:
            continue
        if not force and (now - slot.last_usage_check) < interval_s:
            continue
        await refresh_usage(pool, aid, wake_if_hibernated=False)
        refreshed.append(aid)
    return refreshed


async def refresh_all_usage(
    pool: MultiAccountWorkerPool,
    *,
    wake_if_hibernated: bool = True,
    skip_paused: bool = True,
) -> dict[str, dict[str, Any]]:
    """Refresh configured accounts (skipping paused slots by default so they stay asleep)."""
    ids = list(pool.slots.keys())
    results: dict[str, dict[str, Any]] = {}
    for aid in ids:
        slot = pool.slots.get(aid)
        if slot is None:
            continue
        if skip_paused and slot.paused:
            continue
        snap = await refresh_usage(pool, aid, wake_if_hibernated=wake_if_hibernated)
        results[aid] = snap.to_dict()
    return results
