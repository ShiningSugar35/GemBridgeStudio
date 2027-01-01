"""Background scheduler with monotonic handshake timeout, OAuth fast isolation, and 15m piggyback usage."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import TYPE_CHECKING, Any

from gembridge.core.models import IN_FLIGHT_TASK_STATUSES, TaskCapsule, utc_now_iso
from gembridge.gateway.mcp_hub import GemBridgeHub

if TYPE_CHECKING:
    from gembridge.browser.pool import MultiAccountWorkerPool, RalphLoopSupervisor

logger = logging.getLogger(__name__)

MIN_SUPERVISE_FLOOR_S = 60.0
HANDSHAKE_CHECK_INTERVAL_S = 35.0
HARD_HANDSHAKE_TIMEOUT_S = 90.0
OAUTH_INVALID_CLIENT_ISOLATE_S = 45.0
COLD_CONNECTOR_WARMUP_S = 1800.0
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


def _excluded_accounts_for(cap: TaskCapsule | None) -> set[str]:
    if cap is None:
        return set()
    raw = cap.metadata.get("excluded_accounts") or ""
    return {x.strip() for x in raw.split(",") if x.strip()}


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
        chat_gc_interval_s: float = 600.0,
        chat_gc_batch_size: int = 3,
        chat_reconcile_interval_s: float = 3600.0,
        enable_body_probe_in_gc: bool = False,
        sorry_recheck_interval_s: float = 1800.0,
        stuck_timeout_s: float | None = None,
        hard_handshake_timeout_s: float = HARD_HANDSHAKE_TIMEOUT_S,
        oauth_invalid_client_isolate_s: float = OAUTH_INVALID_CLIENT_ISOLATE_S,
    ) -> None:
        self.hub = hub
        self.worker_pool = worker_pool
        if getattr(self.worker_pool, "running_task_provider", None) is None:
            self.worker_pool.running_task_provider = self.hub.task_store.running_tasks
        if getattr(self.worker_pool, "on_chat_recorded", None) is None:
            self.worker_pool.on_chat_recorded = self.hub.task_store.record_task_chat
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
        self.chat_gc_interval_s = max(0.0, float(chat_gc_interval_s))
        self.chat_gc_batch_size = max(1, int(chat_gc_batch_size))
        self.chat_reconcile_interval_s = max(30.0, float(chat_reconcile_interval_s))
        self.enable_body_probe_in_gc = bool(enable_body_probe_in_gc)
        self.sorry_recheck_interval_s = max(0.0, float(sorry_recheck_interval_s))
        self.hard_handshake_timeout_s = max(1.0, float(hard_handshake_timeout_s))
        self.oauth_invalid_client_isolate_s = max(1.0, float(oauth_invalid_client_isolate_s))
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wake_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_flag = False
        self._last_supervise = 0.0
        self._last_hibernate = 0.0
        self._last_chat_gc_by_account: dict[str, float] = {}
        self._last_chat_reconcile_by_account: dict[str, float] = {}
        self._last_sorry_recheck_by_account: dict[str, float] = {}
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
            claimed_aid = str(payload.get("account_id") or (cap.account_id if cap else "") or "")
            if claimed_aid:
                c_slot = self.worker_pool.slots.get(claimed_aid)
                if c_slot is not None:
                    c_slot.note_connector_ok()
                proj_id = str((cap.project_id if cap else payload.get("project_id")) or "default")
                if self._loop is not None and not self._stop_flag:
                    with contextlib.suppress(RuntimeError):
                        self._loop.call_soon_threadsafe(
                            self._schedule_chat_capture, claimed_aid, proj_id, tid, 0.2
                        )
            iv = compute_base_supervise_interval_s(cap)
            self._current_interval[tid] = iv
            self._next_check_at[tid] = time.monotonic() + iv
            self.notify()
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

    def _schedule_chat_capture(
        self,
        account_id: str,
        project_id: str,
        task_id: str,
        delay_s: float = 0.0,
    ) -> None:
        async def _capture() -> None:
            if delay_s > 0.0:
                await asyncio.sleep(delay_s)
            cap_fn = getattr(self.worker_pool, "capture_task_chat_id", None)
            if callable(cap_fn):
                with contextlib.suppress(Exception):
                    await cap_fn(account_id, project_id, task_id)

        asyncio.create_task(_capture(), name=f"gembridge-chat-cap-{task_id}")

    def _schedule_tab_gc(self, account_id: str, project_id: str, task_id: str) -> None:
        async def _gc_and_wake() -> None:
            with contextlib.suppress(Exception):
                await self.worker_pool.close_task_tab(account_id, project_id, task_id)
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
        if self.is_running:
            return
        self._loop = asyncio.get_running_loop()
        self._wake_event = asyncio.Event()
        self._stop_flag = False
        self._task = asyncio.create_task(self._run_loop(), name="gembridge-scheduler")
        self._wake_event.set()

    async def stop(self) -> None:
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
        ids = self.hub.task_store.resume_paused_for_account(account_id, requeue=True)
        for tid in ids:
            self._dispatched_tasks.discard(tid)
            self._next_check_at.pop(tid, None)
            self._current_interval.pop(tid, None)
        if ids:
            self.notify()
        return ids

    async def _piggyback_refresh_usage_on_dispatch(
        self, *, only_protected_or_exhausted: bool = False
    ) -> None:
        """Refresh due usage (>=15m cooldown); wakes hibernated reserve/exhausted accounts to auto-recover."""
        from gembridge.browser.usage_ops import (
            USAGE_REFRESH_INTERVAL_S,
            account_usage_needs_refresh,
            refresh_usage,
            slot_is_connected,
            slot_is_quota_exhausted,
            slot_is_sorry_cooldown_candidate,
            slot_reserve_percent,
        )

        now_mono = time.monotonic()
        for aid, slot in list(self.worker_pool.slots.items()):
            if not slot_is_connected(slot):
                if self.sorry_recheck_interval_s > 0.0 and slot_is_sorry_cooldown_candidate(slot):
                    anchor = max(
                        slot.last_usage_check,
                        self._last_sorry_recheck_by_account.get(aid, 0.0),
                    )
                    if anchor <= 0.0:
                        # Stamp initial isolation anchor so we always wait a full cooldown window first
                        self._last_sorry_recheck_by_account[aid] = now_mono
                    elif (now_mono - anchor) >= self.sorry_recheck_interval_s:
                        self._last_sorry_recheck_by_account[aid] = now_mono
                        with contextlib.suppress(Exception):
                            await asyncio.wait_for(
                                refresh_usage(self.worker_pool, aid, wake_if_hibernated=True),
                                timeout=40.0,
                            )
                        if not slot.needs_human:
                            self._last_sorry_recheck_by_account.pop(aid, None)
                            self.hub.record_event(
                                "account/sorry_cooldown_recovered",
                                {"account_id": aid},
                            )
                continue
            has_reserve = slot_reserve_percent(slot) > 0
            is_exhausted = slot_is_quota_exhausted(slot)
            must_wake = has_reserve or is_exhausted
            if only_protected_or_exhausted and not must_wake:
                continue
            has_valid_snap = bool(
                slot.usage is not None and slot.usage.ok and slot.usage.fetched_at is not None
            )
            due_by_age = account_usage_needs_refresh(slot, max_age_s=USAGE_REFRESH_INTERVAL_S)
            cooldown_ok = (slot.last_usage_check <= 0.0) or (
                (now_mono - slot.last_usage_check) >= USAGE_REFRESH_INTERVAL_S
            )
            if has_reserve and not has_valid_snap and cooldown_ok:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        refresh_usage(self.worker_pool, aid, wake_if_hibernated=True),
                        timeout=40.0,
                    )
            elif due_by_age and cooldown_ok and (must_wake or not slot.hibernated):
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        refresh_usage(
                            self.worker_pool,
                            aid,
                            wake_if_hibernated=must_wake,
                        ),
                        timeout=40.0,
                    )

    async def _sweep_expired_task_chats(
        self, *, now: float, busy_accounts: set[str]
    ) -> dict[str, int]:
        """Incrementally delete whitelisted terminal task conversations (idle or idle-UI-lock gaps)."""
        if not self.worker_pool.auto_delete_task_chats or self.chat_gc_interval_s <= 0.0:
            return {}
        from gembridge.browser.cdp_client import extract_gemini_chat_id
        from gembridge.browser.usage_ops import slot_is_connected

        swept: dict[str, int] = {}
        for aid, slot in list(self.worker_pool.slots.items()):
            if not slot_is_connected(slot) or slot.ui_lock.locked():
                continue
            is_busy = bool(aid in busy_accounts or slot.tabs)
            if is_busy and len(slot.tabs) >= self.worker_pool.max_concurrent_tabs_per_account:
                continue
            eff_interval = (
                max(self.chat_gc_interval_s, self.chat_gc_interval_s * 1.5)
                if is_busy and self.chat_gc_interval_s >= 60.0
                else self.chat_gc_interval_s
            )
            last_gc = self._last_chat_gc_by_account.get(aid, 0.0)
            if last_gc > 0.0 and (now - last_gc) < eff_interval:
                continue

            active_cids = {
                cid
                for t in slot.tabs.values()
                if (cid := extract_gemini_chat_id(t.chat_url))
            }
            need_reconcile = (not slot.hibernated) and (
                (now - self._last_chat_reconcile_by_account.get(aid, -1e9))
                >= self.chat_reconcile_interval_s
            )
            pending_cids = [
                c
                for c in self.hub.task_store.list_recorded_chats(
                    aid, only_undeleted=True, only_terminal=True
                )
                if c not in active_cids
            ]
            if not pending_cids and not need_reconcile:
                continue

            if need_reconcile:
                self._last_chat_reconcile_by_account[aid] = now
                with contextlib.suppress(Exception):
                    sidebar_items = await self.worker_pool.scan_account_sidebar_chats(aid)
                    if sidebar_items:
                        recovered = self.hub.task_store.reconcile_sidebar_task_chats(
                            aid, sidebar_items, active_chat_ids=active_cids
                        )
                        if self.enable_body_probe_in_gc and hasattr(
                            self.worker_pool, "probe_unrecorded_sidebar_chats"
                        ):
                            unclassified = self.hub.task_store.unclassified_sidebar_chats(
                                aid, sidebar_items, active_chat_ids=active_cids, limit=2
                            )
                            if unclassified:
                                probed = await self.worker_pool.probe_unrecorded_sidebar_chats(
                                    aid, unclassified
                                )
                                recovered.extend(
                                    self.hub.task_store.apply_probed_sidebar_chats(aid, probed)
                                )
                        if recovered:
                            self.hub.record_event(
                                "chat_gc/reconciled",
                                {"account_id": aid, "recovered": len(recovered)},
                            )
                            pending_cids = [
                                c
                                for c in self.hub.task_store.list_recorded_chats(
                                    aid, only_undeleted=True, only_terminal=True
                                )
                                if c not in active_cids
                            ]

            if not pending_cids:
                continue
            self._last_chat_gc_by_account[aid] = now
            batch = list(reversed(pending_cids))[: self.chat_gc_batch_size]
            with contextlib.suppress(Exception):
                res = await self.worker_pool.delete_recorded_chats(
                    aid,
                    batch,
                    on_deleted=self.hub.task_store.mark_chat_deleted,
                    wake_if_hibernated=not is_busy,
                )
                cleared = len(res.get("deleted") or []) + len(res.get("not_found") or [])
                if cleared > 0:
                    swept[aid] = cleared
                    remaining = len(
                        self.hub.task_store.list_recorded_chats(
                            aid, only_undeleted=True, only_terminal=True
                        )
                    )
                    self.hub.record_event(
                        "chat_gc/swept",
                        {
                            "account_id": aid,
                            "deleted": len(res.get("deleted") or []),
                            "not_found": len(res.get("not_found") or []),
                            "remaining": remaining,
                        },
                    )
        return swept

    def _needs_single_handshake_warmup(self, account_id: str, *, now: float) -> bool:
        """Serialize first handshake on cold/recovering OAuth accounts to avoid /token refresh races."""
        slot = self.worker_pool.slots.get(account_id)
        if slot is None:
            return False
        if slot.consecutive_unclaimed_handshakes > 0:
            return True
        if not self.hub.auth.clients:
            return False
        return (
            slot.hibernated
            or slot.last_connector_ok_at <= 0.0
            or (now - slot.last_connector_ok_at) >= COLD_CONNECTOR_WARMUP_S
        )

    async def dispatch_pending(self) -> list[dict[str, Any]]:
        """Dispatch pending TaskCapsules while enforcing per-project & 5-tab account limits."""
        pending = [
            cap
            for cap in self.hub.task_store.pending_tasks()
            if cap.task_id not in self._dispatched_tasks
        ]
        if not pending:
            return []

        from gembridge.browser.usage_ops import plan_balanced_fanout, slot_is_usable

        await self._piggyback_refresh_usage_on_dispatch()

        eligible_ids = {
            s.config.account_id for s in self.worker_pool.slots.values() if slot_is_usable(s)
        }
        if not eligible_ids:
            return []

        plan_now = time.monotonic()
        counts = self.hub.task_store.running_task_counts()
        for aid in eligible_ids:
            counts.setdefault(aid, 0)
        proj_busy = self.hub.task_store.active_projects_by_account()
        for aid in eligible_ids:
            proj_busy.setdefault(aid, set())

        unclaimed_counts: dict[str, int] = {aid: 0 for aid in eligible_ids}
        for running_cap in self.hub.task_store.running_tasks():
            r_aid = running_cap.account_id
            if r_aid in unclaimed_counts and running_cap.status in (
                "dispatched",
                "handoff_pending",
            ):
                unclaimed_counts[r_aid] += 1

        max_tabs = self.worker_pool.max_concurrent_tabs_per_account
        unlocked = self.worker_pool.unlock_single_project_session_limit

        planned: list[tuple[str, TaskCapsule]] = []
        unpinned: list[TaskCapsule] = []
        for cap in pending:
            excl = _excluded_accounts_for(cap)
            if cap.account_id and cap.account_id in self.worker_pool.slots:
                aid = cap.account_id
                if aid not in eligible_ids or aid in excl:
                    continue
                if counts.get(aid, 0) >= max_tabs:
                    continue
                if not unlocked and cap.project_id in proj_busy.get(aid, set()):
                    continue
                if (
                    self._needs_single_handshake_warmup(aid, now=plan_now)
                    and unclaimed_counts.get(aid, 0) >= 1
                ):
                    continue
                counts[aid] = counts.get(aid, 0) + 1
                unclaimed_counts[aid] = unclaimed_counts.get(aid, 0) + 1
                proj_busy.setdefault(aid, set()).add(cap.project_id)
                planned.append((aid, cap))
            else:
                unpinned.append(cap)

        if unpinned:
            for cap in unpinned:
                excl = _excluded_accounts_for(cap)
                warmup_capped = {
                    aid
                    for aid in eligible_ids
                    if self._needs_single_handshake_warmup(aid, now=plan_now)
                    and unclaimed_counts.get(aid, 0) >= 1
                }
                try:
                    assignments = plan_balanced_fanout(
                        self.worker_pool,
                        cap.project_id,
                        [cap],
                        task_counts=counts,
                        active_projects_by_account=proj_busy,
                        enforce_capacity=True,
                        use_git_worktrees=False,
                        excluded_accounts=excl | warmup_capped,
                    )
                except RuntimeError:
                    assignments = []
                if not assignments:
                    continue
                aid = assignments[0].account_id
                counts[aid] = counts.get(aid, 0) + 1
                unclaimed_counts[aid] = unclaimed_counts.get(aid, 0) + 1
                proj_busy.setdefault(aid, set()).add(cap.project_id)
                planned.append((aid, cap))

        results: list[dict[str, Any]] = []
        for account_id, capsule in planned:
            try:
                reset_budget = getattr(self.hub.dispatcher, "reset_turn_budget", None)
                if callable(reset_budget):
                    reset_budget(capsule.task_id)
                res = await self.worker_pool.dispatch_task(account_id, capsule)
                if res.get("status") == "needs_human":
                    self._last_sorry_recheck_by_account[account_id] = time.monotonic()
                    with contextlib.suppress(Exception):
                        await self.worker_pool.close_task_tab(
                            account_id, capsule.project_id, capsule.task_id
                        )
                    outcome = self._release_unclaimed_or_failed_dispatch(
                        capsule,
                        account_id,
                        reason="google_human_verification_required",
                        is_human_auth_block=True,
                    )
                    results.append(
                        {
                            "task_id": capsule.task_id,
                            "account_id": account_id,
                            "status": "needs_human",
                            "failover": outcome,
                        }
                    )
                    continue
                disp_now = time.monotonic()
                status = "dispatched"
                self._dispatched_tasks.add(capsule.task_id)
                self._task_dispatched_at[capsule.task_id] = disp_now
                self.supervisor.note_dispatched(capsule.task_id, at=disp_now)
                self._current_interval[capsule.task_id] = min(
                    HANDSHAKE_CHECK_INTERVAL_S, self.oauth_invalid_client_isolate_s
                )
                self._next_check_at[capsule.task_id] = disp_now + min(
                    HANDSHAKE_CHECK_INTERVAL_S, self.oauth_invalid_client_isolate_s
                )
                self.hub.task_store.mark_dispatched(
                    capsule.task_id,
                    account_id=account_id,
                    status=status,
                    checkpoint_action=str(res.get("status") or "dispatched"),
                )
                if self._loop is not None and not self._stop_flag:
                    with contextlib.suppress(RuntimeError):
                        self._loop.call_soon_threadsafe(
                            self._schedule_chat_capture,
                            account_id,
                            capsule.project_id,
                            capsule.task_id,
                            8.0,
                        )
                results.append({"task_id": capsule.task_id, **res})
            except Exception as exc:  # noqa: BLE001
                if "reached max_concurrent_tabs_per_account" in str(exc):
                    logger.info(
                        "Deferring task %s on %s due to active tab ceiling: %s",
                        capsule.task_id,
                        account_id,
                        exc,
                    )
                    results.append(
                        {
                            "task_id": capsule.task_id,
                            "account_id": account_id,
                            "status": "deferred",
                            "error": str(exc),
                        }
                    )
                    continue
                logger.warning(
                    "Failed dispatching task %s on %s: %s", capsule.task_id, account_id, exc
                )
                self._release_unclaimed_or_failed_dispatch(
                    capsule,
                    account_id,
                    reason=f"dispatch_error:{type(exc).__name__}:{str(exc)[:140]}",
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

    def _release_unclaimed_or_failed_dispatch(
        self,
        capsule: TaskCapsule | None,
        account_id: str,
        *,
        reason: str,
        is_oauth_invalid_client: bool = False,
        is_human_auth_block: bool = False,
        dispatched_at: float | None = None,
    ) -> str:
        """Release slot quota immediately; reassign to healthy alt account or fail fast."""
        from gembridge.browser.usage_ops import slot_is_usable

        if capsule is None:
            return "missing"
        tid = capsule.task_id
        disp_at = (
            dispatched_at
            if dispatched_at is not None
            else self._task_dispatched_at.get(tid)
        )
        self._dispatched_tasks.discard(tid)
        self._task_dispatched_at.pop(tid, None)
        self._next_check_at.pop(tid, None)
        self._current_interval.pop(tid, None)
        for m in self.hub.task_store.list_missions():
            if m.task_id == tid:
                self.supervisor._clear_trackers(m.mission_id)

        slot = self.worker_pool.slots.get(account_id)
        proven_healthy_since_dispatch = (
            not is_oauth_invalid_client
            and not is_human_auth_block
            and slot is not None
            and disp_at is not None
            and slot.last_connector_ok_at >= float(disp_at)
        )
        if slot is not None:
            if is_human_auth_block:
                slot.needs_human = True
                if not slot.needs_human_reason:
                    slot.needs_human_reason = (
                        "触发 Google 登录或异常流量验证（google.com/sorry），"
                        "请点击『进入该gemini主页』完成人工验证后收回后台。"
                    )
            elif is_oauth_invalid_client:
                slot.consecutive_unclaimed_handshakes += 1
                slot.needs_human = True
                slot.needs_human_reason = (
                    "GemBridge OAuth 凭证已失效（invalid_client），"
                    "请点击『连接器授权』删除旧 GemBridge 后重新绑定。"
                )
            elif not proven_healthy_since_dispatch:
                slot.consecutive_unclaimed_handshakes += 1
                if slot.consecutive_unclaimed_handshakes >= 2:
                    slot.needs_human = True
                    slot.needs_human_reason = (
                        "GemBridge 连接器连续未响应（get_pending_task 未被调用），"
                        "请点击『连接器授权』检查该账号的 Gemini 已关联应用。"
                    )

        excl = _excluded_accounts_for(capsule)
        reassigned = int(capsule.metadata.get("handshake_reassignments") or "0")
        alt_usable = any(
            aid != account_id and aid not in excl and slot_is_usable(s)
            for aid, s in self.worker_pool.slots.items()
        )
        same_account_retry_ok = (
            not alt_usable
            and proven_healthy_since_dispatch
            and slot is not None
            and account_id not in excl
            and slot_is_usable(slot)
        )
        if not same_account_retry_ok:
            excl.add(account_id)
        max_hops = (
            max(1, len(self.worker_pool.slots) - 1)
            if is_human_auth_block
            else 1
        )
        if reassigned < max_hops and (alt_usable or same_account_retry_ok):
            with self.hub.task_store._lock:
                capsule.metadata["handshake_reassignments"] = str(reassigned + 1)
                capsule.metadata["excluded_accounts"] = ",".join(sorted(excl))
                capsule.account_id = None
                capsule.status = "pending"
                capsule.updated_at = utc_now_iso()
                self.hub.task_store._persist_task(capsule)
                for m in self.hub.task_store.list_missions():
                    if m.task_id == tid:
                        m.status = "queued"
                        m.updated_at = utc_now_iso()
                        m.checkpoints.append(
                            {"turn": m.turn, "action": "handshake_reassigned", "from": account_id}
                        )
                        self.hub.task_store._persist_mission(m)
            self.notify()
            return "requeued"

        if is_oauth_invalid_client:
            msg = (
                f"[NEEDS_HOST_TAKEOVER] OAuth invalid_client on {account_id} ({reason}): "
                "请在 Gemini Connectors (gemini.google.com/u/0/customize/connectors) 删除旧 GemBridge 连接器后重新绑定。"
            )
        else:
            msg = (
                f"[NEEDS_HOST_TAKEOVER] Handshake unclaimed (get_pending_task unclaimed) "
                f"on {account_id}: {reason}"
            )
        self.hub.task_store.complete_task(tid, status="failed", summary=msg)
        return "failed"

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
        """Advance Ralph-Loop supervision with CDP-independent monotonic handshake timeout."""
        skip = skip_task_ids or set()
        current_now = time.monotonic() if now is None else float(now)
        last_tool_lookup = getattr(self.hub.dispatcher, "last_tool_call_at", None)
        ensure_live = getattr(self.worker_pool, "ensure_live_cdp", None)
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
            last_tool_at = last_tool_lookup(tid) if callable(last_tool_lookup) else None
            if last_tool_at is not None and slot is not None:
                slot.note_connector_ok(at=float(last_tool_at))

            in_handshake = (
                (capsule is not None and capsule.status in ("dispatched", "handoff_pending"))
                or mission.status in ("dispatched", "handoff_pending")
            )
            disp_at = self._task_dispatched_at.get(tid)
            if disp_at is None:
                disp_at = current_now
                self._task_dispatched_at[tid] = disp_at
            handshake_elapsed = max(0.0, current_now - disp_at)

            # Pure server monotonic-clock handshake timeout & invalid_client isolation
            # (Executes BEFORE checking CDP liveness so dead CDP never strands slots!)
            if in_handshake and last_tool_at is None:
                # Only isolate early on invalid_client when explicitly attributed to this account;
                # unattributed /token errors (e.g. a stale connector on a paused account) must never
                # poison healthy accounts or falsely set needs_human=True.
                inv_lookup = getattr(self.hub.auth, "invalid_client_at_for_account", None)
                inv_at = inv_lookup(account_id) if callable(inv_lookup) else None
                oauth_blackhole = (
                    inv_at is not None
                    and float(inv_at) >= (disp_at - 2.0)
                    and handshake_elapsed >= self.oauth_invalid_client_isolate_s
                )
                hard_timed_out = handshake_elapsed >= self.hard_handshake_timeout_s
                if oauth_blackhole or hard_timed_out:
                    if oauth_blackhole and slot is not None:
                        slot.needs_human = True
                    with contextlib.suppress(Exception):
                        await self.worker_pool.close_task_tab(account_id, mission.project_id, tid)
                    self._release_unclaimed_or_failed_dispatch(
                        capsule,
                        account_id,
                        reason=(
                            "oauth_invalid_client_45s"
                            if oauth_blackhole
                            else f"monotonic_timeout_{int(handshake_elapsed)}s"
                        ),
                        is_oauth_invalid_client=oauth_blackhole,
                        dispatched_at=disp_at,
                    )
                    advanced.append(mission.mission_id)
                    continue

            if (
                slot is not None
                and not slot.hibernated
                and callable(ensure_live)
                and (slot.cdp_client is None or not await self.worker_pool._cdp_alive(slot))
            ):
                await ensure_live(slot)

            if slot is None or slot.cdp_client is None or slot.hibernated:
                continue

            base_iv = compute_base_supervise_interval_s(capsule, mission)
            handoff_req = bool(
                capsule is not None and capsule.metadata.get("handoff_requested") == "1"
            )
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
                self._current_interval[tid] = base_iv
                due_at = disp_at + base_iv
                self._next_check_at[tid] = due_at

            if not force and current_now < due_at:
                continue

            from gembridge.browser.usage_ops import (
                slot_is_usable,
                slot_quota_block_reason,
                slot_reserve_percent,
            )

            q_reason = slot_quota_block_reason(slot) if slot_reserve_percent(slot) > 0 else None
            block_cont = bool(q_reason)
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
                prev_turn = mission.turn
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
                if updated.turn != prev_turn:
                    reset_budget = getattr(self.hub.dispatcher, "reset_turn_budget", None)
                    if callable(reset_budget):
                        reset_budget(tid)
                advanced.append(mission.mission_id)
                after_now = time.monotonic() if now is None else float(now)
                cap_after = self.hub.task_store.get_task(tid)
                if updated.status == "queued" and cap_after is not None and cap_after.status == "pending":
                    self._dispatched_tasks.discard(tid)
                    self._next_check_at.pop(tid, None)
                    self._current_interval.pop(tid, None)
                elif updated.status not in IN_FLIGHT_TASK_STATUSES:
                    self._next_check_at.pop(tid, None)
                    self._current_interval.pop(tid, None)
                elif mission.mission_id in self.supervisor._generating_since:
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
                    still_handshake = (
                        cap_after is not None
                        and cap_after.status in ("dispatched", "handoff_pending")
                    ) or updated.status in ("dispatched", "handoff_pending")
                    if (
                        still_handshake
                        and self.supervisor._handshake_retries.get(mission.mission_id, 0) >= 1
                    ):
                        self._current_interval[tid] = max(
                            1.0, (disp_at + self.hard_handshake_timeout_s) - after_now
                        )
                        self._next_check_at[tid] = max(
                            after_now + 1.0, disp_at + self.hard_handshake_timeout_s
                        )
                    else:
                        next_base = compute_base_supervise_interval_s(cap_after, updated)
                        self._current_interval[tid] = next_base
                        self._next_check_at[tid] = after_now + next_base
            except Exception as exc:  # noqa: BLE001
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
        active_projs = self.hub.task_store.active_projects_by_account()
        for aid, slot in list(self.worker_pool.slots.items()):
            aid_projs = active_projs.get(aid, set())
            for key, tab in list(slot.tabs.items()):
                if tab.task_id:
                    cap = self.hub.task_store.get_task(tab.task_id)
                    if cap is None or cap.status in ("completed", "failed", "cancelled"):
                        with contextlib.suppress(Exception):
                            await self.worker_pool.close_task_tab(aid, tab.project_id, tab.task_id)
                        slot.tabs.pop(key, None)
                elif tab.project_id not in aid_projs:
                    with contextlib.suppress(Exception):
                        await self.worker_pool.close_task_tab(aid, tab.project_id, None)
                    slot.tabs.pop(key, None)

    async def run_once(
        self, *, force_supervise: bool = False, force_hibernate: bool = False
    ) -> dict[str, Any]:
        """Execute one scheduling cycle (reap -> dispatch -> supervise -> hibernate; zero background usage poll)."""
        now = time.monotonic()
        await self._reap_terminal_task_tabs()
        await self._piggyback_refresh_usage_on_dispatch(only_protected_or_exhausted=True)
        dispatched = await self.dispatch_pending()
        dispatched_ids = {
            str(item["task_id"]) for item in dispatched if item.get("task_id")
        }
        busy_accounts = set(self.hub.task_store.running_task_counts().keys())

        supervised: list[str] = []
        has_due_missions = any(
            now >= due for tid, due in self._next_check_at.items() if tid not in dispatched_ids
        )
        has_handshake_missions = any(
            m.status in ("dispatched", "handoff_pending") and m.task_id not in dispatched_ids
            for m in self.hub.task_store.list_missions()
        )
        if (
            force_supervise
            or has_due_missions
            or has_handshake_missions
            or (now - self._last_supervise) >= max(MIN_SUPERVISE_FLOOR_S, self.supervise_interval_s)
        ):
            supervised = await self.supervise_missions(
                skip_task_ids=dispatched_ids,
                force=force_supervise,
                now=now,
            )
            self._last_supervise = now

        swept_chats = await self._sweep_expired_task_chats(
            now=time.monotonic(),
            busy_accounts=set(self.hub.task_store.running_task_counts().keys()),
        )

        hibernated: list[str] = []
        if force_hibernate or (now - self._last_hibernate) >= self.hibernate_interval_s:
            hibernated = await self.worker_pool.hibernate_idle(busy_accounts=busy_accounts)
            self._last_hibernate = now

        return {
            "dispatched": dispatched,
            "supervised": supervised,
            "hibernated": hibernated,
            "swept_chats": swept_chats,
        }

    async def _run_loop(self) -> None:
        assert self._wake_event is not None
        while not self._stop_flag:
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
