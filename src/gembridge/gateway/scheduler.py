"""Background scheduler wiring task queue -> worker pool -> Ralph-Loop -> hibernation."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import TYPE_CHECKING, Any

from gembridge.gateway.mcp_hub import GemBridgeHub

if TYPE_CHECKING:
    from gembridge.browser.pool import MultiAccountWorkerPool, RalphLoopSupervisor

logger = logging.getLogger(__name__)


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
        stuck_timeout_s: float = 180.0,
    ) -> None:
        self.hub = hub
        self.worker_pool = worker_pool
        if supervisor is None:
            from gembridge.browser.pool import RalphLoopSupervisor

            supervisor = RalphLoopSupervisor(hub.task_store, stuck_timeout_s=stuck_timeout_s)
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

        # Subscribe so newly enqueued tasks wake the scheduler immediately
        self.hub.task_store.set_enqueue_listener(self._on_task_enqueued)

    def _on_task_enqueued(self, _capsule: Any) -> None:
        self.notify()

    def notify(self) -> None:
        """Wake the scheduler loop immediately (thread-safe)."""
        if self._loop is None or self._wake_event is None:
            return
        try:
            self._loop.call_soon_threadsafe(self._wake_event.set)
        except RuntimeError:
            # Event loop already closed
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
        # Trigger an initial pass for any pre-queued missions persisted on disk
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

    def requeue_paused_for_account(self, account_id: str) -> list[str]:
        """Put paused-by-user tasks back in the queue when the browser had to be closed."""
        ids = self.hub.task_store.resume_paused_for_account(account_id, requeue=True)
        for tid in ids:
            self._dispatched_tasks.discard(tid)
        if ids:
            self.notify()
        return ids

    async def dispatch_pending(self) -> list[dict[str, Any]]:
        """Dispatch any pending TaskCapsules across eligible worker accounts."""
        pending = [
            cap
            for cap in self.hub.task_store.pending_tasks()
            if cap.task_id not in self._dispatched_tasks
        ]
        if not pending:
            return []

        from gembridge.browser.usage_ops import slot_is_usable

        eligible = [s for s in self.worker_pool.slots.values() if slot_is_usable(s)]
        if not eligible:
            return []

        results: list[dict[str, Any]] = []
        # Separate explicitly pinned tasks from unpinned tasks for parallel fan-out
        unpinned = [c for c in pending if not (c.account_id and c.account_id in self.worker_pool.slots)]
        pinned = [c for c in pending if c.account_id and c.account_id in self.worker_pool.slots]

        planned: list[tuple[str, Any]] = [(str(c.account_id), c) for c in pinned]
        if unpinned:
            # Group by project_id for balanced round-robin fan-out
            by_proj: dict[str, list[Any]] = {}
            for cap in unpinned:
                by_proj.setdefault(cap.project_id, []).append(cap)
            for proj_id, proj_tasks in by_proj.items():
                from gembridge.browser.usage_ops import plan_balanced_fanout

                try:
                    assignments = plan_balanced_fanout(
                        self.worker_pool,
                        proj_id,
                        proj_tasks,
                        task_counts=self.hub.task_store.running_task_counts(),
                        use_git_worktrees=True,
                    )
                except RuntimeError:
                    assignments = []
                task_map = {t.task_id: t for t in proj_tasks}
                for asn in assignments:
                    planned.append((asn.account_id, task_map[asn.task_id]))

        for account_id, capsule in planned:
            try:
                res = await self.worker_pool.dispatch_task(account_id, capsule)
                status = "needs_human" if res.get("status") == "needs_human" else "running"
                self._dispatched_tasks.add(capsule.task_id)
                self._task_dispatched_at[capsule.task_id] = time.monotonic()
                self.hub.task_store.mark_dispatched(
                    capsule.task_id,
                    account_id=account_id,
                    status=status,
                    checkpoint_action=str(res.get("status") or "dispatched"),
                )
                results.append({"task_id": capsule.task_id, **res})
            except Exception as exc:  # noqa: BLE001 - isolate single-task dispatch failure
                logger.warning("Failed dispatching task %s on %s: %s", capsule.task_id, account_id, exc)
                self.hub.task_store.mark_dispatched(
                    capsule.task_id,
                    account_id=account_id,
                    status="needs_human",
                    checkpoint_action=f"dispatch_error:{type(exc).__name__}",
                )
                results.append(
                    {"task_id": capsule.task_id, "account_id": account_id, "status": "error", "error": str(exc)}
                )
        return results

    async def supervise_missions(self, *, skip_task_ids: set[str] | None = None) -> list[str]:
        """Advance Ralph-Loop supervision by one tick for every running mission."""
        skip = skip_task_ids or set()
        last_tool_lookup = getattr(self.hub.dispatcher, "last_tool_call_at", None)
        advanced: list[str] = []
        for mission in self.hub.task_store.list_missions():
            if mission.status != "running" or mission.task_id in skip:
                continue
            capsule = self.hub.task_store.get_task(mission.task_id)
            account_id = capsule.account_id if capsule else None
            if not account_id:
                continue
            slot = self.worker_pool.slots.get(account_id)
            if slot is None or slot.cdp_client is None or slot.hibernated:
                continue
            tab = slot.tabs.get(mission.project_id)
            session_id = tab.session_id if tab is not None else None
            last_tool_at = (
                last_tool_lookup(mission.task_id) if callable(last_tool_lookup) else None
            )
            try:
                await self.supervisor.step_mission(
                    mission.mission_id,
                    slot.cdp_client,
                    session_id=session_id,
                    last_tool_call_at=last_tool_at,
                    dispatched_at=self._task_dispatched_at.get(mission.task_id),
                )
                advanced.append(mission.mission_id)
            except Exception as exc:  # noqa: BLE001 - keep loop alive across transient CDP errors
                logger.warning("Ralph-Loop tick failed for %s: %s", mission.mission_id, exc)
        return advanced

    async def run_once(self, *, force_supervise: bool = False, force_hibernate: bool = False) -> dict[str, Any]:
        """Execute one scheduling cycle (dispatch -> supervise -> idle hibernate)."""
        now = time.monotonic()
        busy_accounts = set(self.hub.task_store.running_task_counts().keys())
        from gembridge.browser.usage_ops import refresh_due_usage

        # Never open the settings menu on an account currently executing a task.
        await refresh_due_usage(self.worker_pool, busy_accounts=busy_accounts)
        dispatched = await self.dispatch_pending()
        dispatched_ids = {
            str(item["task_id"]) for item in dispatched if item.get("task_id")
        }

        supervised: list[str] = []
        if force_supervise or (now - self._last_supervise) >= self.supervise_interval_s:
            supervised = await self.supervise_missions(skip_task_ids=dispatched_ids)
            self._last_supervise = now

        hibernated: list[str] = []
        if force_hibernate or (now - self._last_hibernate) >= self.hibernate_interval_s:
            hibernated = await self.worker_pool.hibernate_idle(busy_accounts=busy_accounts)
            self._last_hibernate = now

        return {
            "dispatched": dispatched,
            "supervised": supervised,
            "hibernated": hibernated,
        }

    async def _run_loop(self) -> None:
        assert self._wake_event is not None
        while not self._stop_flag:
            try:
                await self.run_once()
            except Exception:
                logger.exception("Unexpected error in BackgroundMissionScheduler")
            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self.supervise_interval_s)
            except TimeoutError:
                continue
