"""Background scheduler with 60s-floor adaptive supervision, 5-tab capacity, and zero-lag wake."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import TYPE_CHECKING, Any

from gembridge.core.models import IN_FLIGHT_TASK_STATUSES, TaskCapsule
from gembridge.gateway.mcp_hub import GemBridgeHub

if TYPE_CHECKING:
    from gembridge.browser.pool import MultiAccountWorkerPool, RalphLoopSupervisor

logger = logging.getLogger(__name__)

MIN_SUPERVISE_FLOOR_S = 60.0
HANDSHAKE_CHECK_INTERVAL_S = 65.0
MAX_SUPERVISE_BACKOFF_S = 600.0


def compute_base_supervise_interval_s(
    capsule: TaskCapsule | None,
    mission: Any | None = None,
) -> float:
    """Compute adaptive supervision interval with a strict 60.0s hard floor."""
    status = getattr(capsule, "status", None) or getattr(mission, "status", "running")
    if status in ("dispatched", "handoff_pending"):
        return HANDSHAKE_CHECK_INTERVAL_S

    exp = getattr(capsule, "expected_duration_s", None)
    if exp is None and mission is not None:
        exp = getattr(mission, "expected_duration_s", None)
    if exp is not None:
        return max(MIN_SUPERVISE_FLOOR_S, min(MAX_SUPERVISE_BACKOFF_S, float(exp) * 0.5))

    mode = str(
        getattr(capsule, "execution_mode", None)
        or getattr(mission, "execution_mode", "chat")
        or "chat"
    ).lower()
    if mode == "task":
        return 180.0
    weight = str(getattr(capsule, "task_weight", "deep") or "deep").lower()
    return 75.0 if weight == "fast" else 150.0


class BackgroundMissionScheduler:
    """Runs inside FastAPI lifespan to dispatch queued tasks, supervise Ralph-Loop, and hibernate."""

    def __init__(
        self,
        hub: GemBridgeHub,
        worker_pool: MultiAccountWorkerPool,
        *,
        supervisor: RalphLoopSupervisor | None = None,
        supervise_interval_s: float = 60.0,
        hibernate_interval_s: float = 30.0,
        stuck_timeout_s: float | None = None,
    ) -> None:
        self.hub = hub
        self.worker_pool = worker_pool
        if supervisor is None:
            from gembridge.browser.pool import RalphLoopSupervisor

            supervisor = RalphLoopSupervisor(
                hub.task_store,
                worker_pool=worker_pool,
                stuck_timeout_s=stuck_timeout_s,
                app_name=hub.server_name,
            )
        else:
            if supervisor.worker_pool is None:
                supervisor.worker_pool = worker_pool
        self.supervisor = supervisor
        self.supervise_interval_s = max(0.05, float(supervise_interval_s))
        self.hibernate_interval_s = max(0.1, float(hibernate_interval_s))
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wake_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_flag = False
        self._last_supervise = 0.0
        self._last_hibernate = 0.0
        self._dispatched_tasks: set[str] = set()
        self._task_dispatched_at: dict[str, float] = {}
        self._next_check_at: dict[str, float] = {}
        self._current_interval: dict[str, float] = {}

        self.hub.task_store.set_enqueue_listener(self._on_task_enqueued)
        self.hub.task_store.add_state_listener(self._on_task_state_event)

    def _on_task_enqueued(self, _capsule: Any) -> None:
        self.notify()

    def _on_task_state_event(self, event: str, payload: dict[str, Any]) -> None:
        tid = str(payload.get("task_id") or "")
        if not tid:
            return
        if event == "task/claimed":
            cap = self.hub.task_store.get_task(tid)
            iv = compute_base_supervise_interval_s(cap)
            self._current_interval[tid] = iv
            self._next_check_at[tid] = time.monotonic() + iv
            return
        if event == "task/handoff_requested":
            self._next_check_at[tid] = time.monotonic() + 8.0
            self.notify()
            return
        if event in ("task/completed", "task/failed"):
            status = str(payload.get("status") or "")
            if status in ("completed", "failed", "cancelled"):
                self._dispatched_tasks.discard(tid)
                self._task_dispatched_at.pop(tid, None)
                self._next_check_at.pop(tid, None)
                self._current_interval.pop(tid, None)
                account_id = payload.get("account_id")
                project_id = str(payload.get("project_id") or "default")
                if account_id and self._loop is not None and not self._stop_flag:
                    try:
                        self._loop.call_soon_threadsafe(
                            self._schedule_tab_gc, str(account_id), project_id, tid
                        )
                    except RuntimeError:
                        pass
                else:
                    self.notify()

    def _schedule_tab_gc(self, account_id: str, project_id: str, task_id: str) -> None:
        async def _gc_and_wake() -> None:
            captured: str | None = None
            slot = self.worker_pool.slots.get(account_id)
            if slot is not None:
                tab = self.worker_pool.get_tab_for_task(account_id, project_id, task_id)
                if tab is not None:
                    with contextlib.suppress(Exception):
                        captured = await self.worker_pool.capture_tab_chat_id(slot, tab)
            with contextlib.suppress(Exception):
                await self.worker_pool.close_task_tab(account_id, project_id, task_id)
            if self.worker_pool.auto_delete_task_chats and captured:
                with contextlib.suppress(Exception):
                    await self.worker_pool.delete_recorded_chats(
                        account_id,
                        [captured],
                        on_deleted=self.hub.task_store.mark_chat_deleted,
                        wake_if_hibernated=False,
                    )
            self.notify()

        asyncio.create_task(_gc_and_wake(), name=f"gembridge-tab-gc-{task_id}")

    def notify(self) -> None:
        """Wake the scheduler loop immediately (thread-safe)."""
        if self._loop is None or self._wake_event is None:
            return
        try:
            self._loop.call_soon_threadsafe(self._wake_event.set)
        except RuntimeError:
            return

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        """Start the background scheduling task inside the active event loop."""
        if self.is_running:
            return
        self._loop = asyncio.get_running_loop()
        self._wake_event = asyncio.Event()
        self._stop_flag = False
        self._task = asyncio.create_task(self._run_loop(), name="gembridge-scheduler")
        self._wake_event.set()

    async def stop(self) -> None:
        """Stop the scheduler task cleanly without leaving dangling coroutines."""
        self._stop_flag = True
        if self._wake_event is not None:
            self._wake_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        self.hub.task_store.set_enqueue_listener(None)
        self.hub.task_store.remove_state_listener(self._on_task_state_event)

    def requeue_paused_for_account(self, account_id: str) -> list[str]:
        """Put paused-by-user tasks back in the queue when the browser had to be closed."""
        ids = self.hub.task_store.resume_paused_for_account(account_id, requeue=True)
        for tid in ids:
            self._dispatched_tasks.discard(tid)
            self._next_check_at.pop(tid, None)
            self._current_interval.pop(tid, None)
        if ids:
            self.notify()
        return ids

    async def dispatch_pending(self) -> list[dict[str, Any]]:
        """Dispatch pending TaskCapsules while enforcing per-project & 5-tab account limits."""
        pending = [
            cap
            for cap in self.hub.task_store.pending_tasks()
            if cap.task_id not in self._dispatched_tasks
        ]
        if not pending:
            return []

        from gembridge.browser.usage_ops import (
            account_usage_needs_refresh,
            plan_balanced_fanout,
            refresh_usage,
            slot_is_connected,
            slot_is_usable,
            slot_reserve_percent,
        )

        # For accounts enforcing a quota reserve floor, refresh missing/stale usage first
        # (uses a dedicated /usage tab so active conversations stay undisturbed).
        for aid, slot in list(self.worker_pool.slots.items()):
            if not slot_is_connected(slot) or slot_reserve_percent(slot) <= 0:
                continue
            if account_usage_needs_refresh(slot):
                with contextlib.suppress(Exception):
                    await refresh_usage(self.worker_pool, aid, wake_if_hibernated=True)

        eligible_ids = {
            s.config.account_id for s in self.worker_pool.slots.values() if slot_is_usable(s)
        }
        if not eligible_ids:
            return []

        counts = self.hub.task_store.running_task_counts()
        for aid in eligible_ids:
            counts.setdefault(aid, 0)
        proj_busy = self.hub.task_store.active_projects_by_account()
        for aid in eligible_ids:
            proj_busy.setdefault(aid, set())

        max_tabs = self.worker_pool.max_concurrent_tabs_per_account
        unlocked = self.worker_pool.unlock_single_project_session_limit

        planned: list[tuple[str, TaskCapsule]] = []
        unpinned: list[TaskCapsule] = []
        for cap in pending:
            if cap.account_id and cap.account_id in self.worker_pool.slots:
                aid = cap.account_id
                if aid not in eligible_ids:
                    continue
                if counts.get(aid, 0) >= max_tabs:
                    continue
                if not unlocked and cap.project_id in proj_busy.get(aid, set()):
                    continue
                counts[aid] = counts.get(aid, 0) + 1
                proj_busy.setdefault(aid, set()).add(cap.project_id)
                planned.append((aid, cap))
            else:
                unpinned.append(cap)

        if unpinned:
            # Preserve FIFO fairness across projects while balancing across accounts
            for cap in unpinned:
                try:
                    assignments = plan_balanced_fanout(
                        self.worker_pool,
                        cap.project_id,
                        [cap],
                        task_counts=counts,
                        active_projects_by_account=proj_busy,
                        enforce_capacity=True,
                        use_git_worktrees=False,
                    )
                except RuntimeError:
                    assignments = []
                if not assignments:
                    continue
                aid = assignments[0].account_id
                counts[aid] = counts.get(aid, 0) + 1
                proj_busy.setdefault(aid, set()).add(cap.project_id)
                planned.append((aid, cap))

        results: list[dict[str, Any]] = []
        for account_id, capsule in planned:
            try:
                res = await self.worker_pool.dispatch_task(account_id, capsule)
                disp_now = time.monotonic()
                status = (
                    "needs_human" if res.get("status") == "needs_human" else "dispatched"
                )
                self._dispatched_tasks.add(capsule.task_id)
                self._task_dispatched_at[capsule.task_id] = disp_now
                self.supervisor.note_dispatched(capsule.task_id, at=disp_now)
                self._current_interval[capsule.task_id] = HANDSHAKE_CHECK_INTERVAL_S
                self._next_check_at[capsule.task_id] = disp_now + HANDSHAKE_CHECK_INTERVAL_S
                self.hub.task_store.mark_dispatched(
                    capsule.task_id,
                    account_id=account_id,
                    status=status,
                    checkpoint_action=str(res.get("status") or "dispatched"),
                )
                results.append({"task_id": capsule.task_id, **res})
            except Exception as exc:  # noqa: BLE001 - isolate single-task dispatch failure
                logger.warning(
                    "Failed dispatching task %s on %s: %s", capsule.task_id, account_id, exc
                )
                self.hub.task_store.mark_dispatched(
                    capsule.task_id,
                    account_id=account_id,
                    status="needs_human",
                    checkpoint_action=f"dispatch_error:{type(exc).__name__}",
                )
                results.append(
                    {
                        "task_id": capsule.task_id,
                        "account_id": account_id,
                        "status": "error",
                        "error": str(exc),
                    }
                )
        return results

    def next_check_at_for(self, task_id: str) -> float | None:
        return self._next_check_at.get(task_id)

    def current_interval_for(self, task_id: str) -> float | None:
        return self._current_interval.get(task_id)

    async def supervise_missions(
        self,
        *,
        skip_task_ids: set[str] | None = None,
        force: bool = False,
        now: float | None = None,
    ) -> list[str]:
        """Advance Ralph-Loop supervision only for missions whose adaptive timer is due."""
        skip = skip_task_ids or set()
        current_now = time.monotonic() if now is None else float(now)
        last_tool_lookup = getattr(self.hub.dispatcher, "last_tool_call_at", None)
        advanced: list[str] = []

        for mission in self.hub.task_store.list_missions():
            if mission.status not in IN_FLIGHT_TASK_STATUSES or mission.task_id in skip:
                continue
            tid = mission.task_id
            capsule = self.hub.task_store.get_task(tid)
            account_id = capsule.account_id if capsule else None
            if not account_id:
                continue
            slot = self.worker_pool.slots.get(account_id)
            if slot is None or slot.cdp_client is None or slot.hibernated:
                continue

            base_iv = compute_base_supervise_interval_s(capsule, mission)
            last_tool_at = (
                last_tool_lookup(tid) if callable(last_tool_lookup) else None
            )

            handoff_req = bool(
                capsule is not None and capsule.metadata.get("handoff_requested") == "1"
            )
            # Active MCP heartbeat automatically postpones next supervision check (0 CDP queries!)
            if (
                last_tool_at is not None
                and not handoff_req
                and (capsule is None or capsule.status == "running")
            ):
                deferred_until = float(last_tool_at) + base_iv
                if deferred_until > self._next_check_at.get(tid, 0.0):
                    self._current_interval[tid] = base_iv
                    self._next_check_at[tid] = deferred_until

            due_at = self._next_check_at.get(tid)
            if due_at is None:
                disp_at = self._task_dispatched_at.get(tid, current_now)
                self._current_interval[tid] = base_iv
                due_at = disp_at + base_iv
                self._next_check_at[tid] = due_at

            if not force and current_now < due_at:
                continue

            from gembridge.browser.usage_ops import (
                slot_is_usable,
                slot_quota_action,
                slot_quota_block_reason,
                slot_reserve_percent,
            )

            q_reason = slot_quota_block_reason(slot) if slot_reserve_percent(slot) > 0 else None
            block_cont = bool(q_reason) and slot_quota_action(slot) == "drain"
            has_alt = block_cont and any(
                other_id != account_id and slot_is_usable(other_slot)
                for other_id, other_slot in self.worker_pool.slots.items()
            )
            tab = self.worker_pool.get_tab_for_task(account_id, mission.project_id, tid)
            session_id = tab.session_id if tab is not None else None
            if tab is not None:
                with contextlib.suppress(Exception):
                    await self.worker_pool.capture_tab_chat_id(slot, tab)
            try:
                updated = await self.supervisor.step_mission(
                    mission.mission_id,
                    slot.cdp_client,
                    session_id=session_id,
                    last_tool_call_at=last_tool_at,
                    dispatched_at=self._task_dispatched_at.get(tid),
                    account_id=account_id,
                    tab=tab,
                    block_same_account_continuation=block_cont,
                    has_alternative_account=has_alt,
                    quota_block_reason=q_reason,
                )
                advanced.append(mission.mission_id)
                after_now = time.monotonic() if now is None else float(now)
                cap_after = self.hub.task_store.get_task(tid)
                if updated.status == "queued" and cap_after is not None and cap_after.status == "pending":
                    # Drained onto queue for transfer to another healthy account!
                    self._dispatched_tasks.discard(tid)
                    self._next_check_at.pop(tid, None)
                    self._current_interval.pop(tid, None)
                elif updated.status not in IN_FLIGHT_TASK_STATUSES:
                    self._next_check_at.pop(tid, None)
                    self._current_interval.pop(tid, None)
                elif mission.mission_id in self.supervisor._generating_since:
                    # Still generating -> fast 10s recheck if handoff requested, else 1.5x backoff
                    still_handoff_req = bool(
                        cap_after is not None and cap_after.metadata.get("handoff_requested") == "1"
                    )
                    prev_iv = self._current_interval.get(tid, base_iv)
                    next_iv = (
                        10.0
                        if still_handoff_req
                        else min(MAX_SUPERVISE_BACKOFF_S, max(MIN_SUPERVISE_FLOOR_S, prev_iv * 1.5))
                    )
                    self._current_interval[tid] = next_iv
                    self._next_check_at[tid] = after_now + next_iv
                else:
                    next_base = compute_base_supervise_interval_s(cap_after, updated)
                    self._current_interval[tid] = next_base
                    self._next_check_at[tid] = after_now + next_base
            except Exception as exc:  # noqa: BLE001 - keep loop alive across transient CDP errors
                logger.warning("Ralph-Loop tick failed for %s: %s", mission.mission_id, exc)
                self._next_check_at[tid] = current_now + MIN_SUPERVISE_FLOOR_S
        return advanced

    def _compute_sleep_timeout_s(self, now: float) -> float:
        candidates: list[float] = [max(MIN_SUPERVISE_FLOOR_S, self.supervise_interval_s)]
        if self._next_check_at:
            earliest = min(self._next_check_at.values())
            candidates.append(max(0.2, earliest - now))
        if any(not s.hibernated for s in self.worker_pool.slots.values()):
            candidates.append(self.hibernate_interval_s)
        return min(candidates)

    async def _reap_terminal_task_tabs(self) -> None:
        """Close tabs bound to tasks that already reached a terminal state before dispatching."""
        for aid, slot in list(self.worker_pool.slots.items()):
            for tab in list(slot.tabs.values()):
                if not tab.task_id:
                    continue
                cap = self.hub.task_store.get_task(tab.task_id)
                if cap is None or cap.status in ("completed", "failed", "cancelled"):
                    captured: str | None = None
                    with contextlib.suppress(Exception):
                        captured = await self.worker_pool.capture_tab_chat_id(slot, tab)
                    with contextlib.suppress(Exception):
                        await self.worker_pool.close_task_tab(aid, tab.project_id, tab.task_id)
                    if self.worker_pool.auto_delete_task_chats and captured:
                        with contextlib.suppress(Exception):
                            await self.worker_pool.delete_recorded_chats(
                                aid,
                                [captured],
                                on_deleted=self.hub.task_store.mark_chat_deleted,
                                wake_if_hibernated=False,
                            )

    async def _enforce_hard_stop_quotas(self) -> list[str]:
        """Pause in-flight tasks immediately on accounts configured with quota_action='hard_stop'."""
        from gembridge.browser.usage_ops import (
            slot_quota_action,
            slot_quota_block_reason,
            slot_reserve_percent,
        )

        paused_ids: list[str] = []
        for aid, slot in list(self.worker_pool.slots.items()):
            if slot_reserve_percent(slot) <= 0 or slot_quota_action(slot) != "hard_stop":
                continue
            reason = slot_quota_block_reason(slot)
            if not reason:
                continue
            notice = f"quota_reserve_reached (hard_stop): {reason}"
            active_for_acct = [
                t
                for t in self.hub.task_store.running_tasks()
                if t.account_id == aid
            ]
            if not active_for_acct:
                continue
            for cap in active_for_acct:
                solidify = getattr(self.hub.task_store, "solidify_handoff_baton", None)
                if callable(solidify):
                    with contextlib.suppress(Exception):
                        solidify(cap.task_id)
                tab = self.worker_pool.get_tab_for_task(aid, cap.project_id, cap.task_id)
                if tab is not None:
                    with contextlib.suppress(Exception):
                        await self.worker_pool.capture_tab_chat_id(slot, tab)
                with contextlib.suppress(Exception):
                    await self.worker_pool.close_task_tab(aid, cap.project_id, cap.task_id)
            paused_now = self.hub.task_store.pause_running_for_account(aid, notice)
            for tid in paused_now:
                self._next_check_at.pop(tid, None)
                self._current_interval.pop(tid, None)
                paused_ids.append(tid)
        return paused_ids

    async def run_once(
        self, *, force_supervise: bool = False, force_hibernate: bool = False
    ) -> dict[str, Any]:
        """Execute one scheduling cycle (reap -> usage/hard_stop -> dispatch -> supervise -> hibernate)."""
        now = time.monotonic()
        await self._reap_terminal_task_tabs()
        busy_accounts = set(self.hub.task_store.running_task_counts().keys())
        from gembridge.browser.usage_ops import (
            account_usage_needs_refresh,
            refresh_due_usage,
            refresh_usage,
            slot_is_connected,
            slot_reserve_percent,
        )

        await refresh_due_usage(self.worker_pool, busy_accounts=busy_accounts)
        # Also refresh stale usage for busy accounts that have reserve protection enabled
        # (uses a dedicated /usage tab so active chat tabs stay untouched).
        for aid in list(busy_accounts):
            slot = self.worker_pool.slots.get(aid)
            if (
                slot is not None
                and slot_is_connected(slot)
                and slot_reserve_percent(slot) > 0
                and account_usage_needs_refresh(slot)
                and not slot.ui_lock.locked()
            ):
                with contextlib.suppress(Exception):
                    await refresh_usage(self.worker_pool, aid, wake_if_hibernated=False)
        hard_stopped = await self._enforce_hard_stop_quotas()
        dispatched = await self.dispatch_pending()
        dispatched_ids = {
            str(item["task_id"]) for item in dispatched if item.get("task_id")
        }
        busy_accounts = set(self.hub.task_store.running_task_counts().keys())

        supervised: list[str] = []
        has_due_missions = any(
            now >= due for tid, due in self._next_check_at.items() if tid not in dispatched_ids
        )
        if (
            force_supervise
            or has_due_missions
            or (now - self._last_supervise) >= max(MIN_SUPERVISE_FLOOR_S, self.supervise_interval_s)
        ):
            supervised = await self.supervise_missions(
                skip_task_ids=dispatched_ids,
                force=force_supervise,
                now=now,
            )
            self._last_supervise = now

        hibernated: list[str] = []
        if force_hibernate or (now - self._last_hibernate) >= self.hibernate_interval_s:
            hibernated = await self.worker_pool.hibernate_idle(busy_accounts=busy_accounts)
            self._last_hibernate = now

        return {
            "dispatched": dispatched,
            "supervised": supervised,
            "hibernated": hibernated,
            "hard_stopped": hard_stopped,
        }

    async def _run_loop(self) -> None:
        assert self._wake_event is not None
        while not self._stop_flag:
            # CRITICAL: clear BEFORE run_once() so concurrent enqueues/completions are never swallowed!
            self._wake_event.clear()
            try:
                await self.run_once()
            except Exception:
                logger.exception("Unexpected error in BackgroundMissionScheduler")
            sleep_s = self._compute_sleep_timeout_s(time.monotonic())
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=sleep_s)
            except (asyncio.TimeoutError, TimeoutError):
                continue
