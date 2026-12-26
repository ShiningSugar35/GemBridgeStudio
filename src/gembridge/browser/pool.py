"""Multi-account Gemini Web worker pool, tab multiplexing, hibernation, and Ralph-Loop."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from gembridge.browser.auto_allow import install_auto_allow_via_cdp
from gembridge.browser.cdp_client import (
    AccountCapabilities,
    CDPClient,
    classify_and_select_model,
    wait_for_cdp_debugger_url,
)
from gembridge.browser.isolator import DesktopIsolator, IsolatedProcess
from gembridge.browser.resolver import BrowserEnvironmentResolver
from gembridge.browser.usage import UsageSnapshot
from gembridge.core.models import AccountSlotConfig, TaskCapsule
from gembridge.gateway.tools import MissionRecord, TaskRuntimeStore


@dataclass(slots=True)
class TabSession:
    account_id: str
    project_id: str
    target_id: str
    chat_url: str = "https://gemini.google.com/app"
    session_id: str | None = None
    last_used_at: float = field(default_factory=time.monotonic)
    tool_calls: int = 0
    completed_tasks: int = 0


@dataclass(slots=True)
class WorkerSlotState:
    config: AccountSlotConfig
    cdp_port: int
    profile_dir: Path
    isolated_proc: IsolatedProcess | None = None
    cdp_client: CDPClient | None = None
    capabilities: AccountCapabilities | None = None
    tabs: dict[str, TabSession] = field(default_factory=dict)
    last_active_at: float = field(default_factory=time.monotonic)
    hibernated: bool = True
    needs_human: bool = False
    visible: bool = False
    paused: bool = False
    usage: UsageSnapshot | None = None
    last_usage_check: float = 0.0


@dataclass(frozen=True, slots=True)
class FanoutAssignment:
    task_id: str
    account_id: str
    project_id: str
    worktree_branch: str | None = None


CDPFactory = Callable[[WorkerSlotState], Awaitable[CDPClient]]
DebuggerURLResolver = Callable[[int], Awaitable[str]]


class MultiAccountWorkerPool:
    """Manages isolated Gemini account browser slots with tab multiplexing and hibernation."""

    def __init__(
        self,
        *,
        resolver: BrowserEnvironmentResolver | None = None,
        isolator: DesktopIsolator | None = None,
        cdp_factory: CDPFactory | None = None,
        debugger_url_resolver: DebuggerURLResolver | None = None,
        idle_hibernate_s: float = 900.0,
        base_cdp_port: int = 9320,
        app_names: list[str] | None = None,
        max_tab_tool_calls: int = 36,
        max_tab_tasks: int = 3,
        storage_root: Path | str | None = None,
    ) -> None:
        self.storage_root: Path | None = Path(storage_root) if storage_root is not None else None
        self.resolver = resolver or BrowserEnvironmentResolver()
        self.isolator = isolator or DesktopIsolator()
        self._cdp_factory = cdp_factory
        self._debugger_url_resolver: DebuggerURLResolver = (
            debugger_url_resolver or wait_for_cdp_debugger_url
        )
        self.idle_hibernate_s = max(1.0, float(idle_hibernate_s))
        self.base_cdp_port = int(base_cdp_port)
        self.app_names = list(app_names or ["GemBridge"])
        self.max_tab_tool_calls = max(1, int(max_tab_tool_calls))
        self.max_tab_tasks = max(1, int(max_tab_tasks))
        self.running_task_provider: Callable[[], list[Any]] | None = None
        self.slots: dict[str, WorkerSlotState] = {}

    def _allocate_port(self, requested: int | None) -> int:
        used = {s.cdp_port for s in self.slots.values()}
        if requested is not None:
            if requested in used:
                raise ValueError(f"CDP port collision detected: {requested}")
            return requested
        port = self.base_cdp_port
        while port in used:
            port += 1
        return port

    def register_account(self, config: AccountSlotConfig) -> WorkerSlotState:
        """Register 1 Account = 1 Isolated Profile Dir + 1 Dedicated Loopback CDP Port."""
        if config.account_id in self.slots:
            return self.slots[config.account_id]
        port = self._allocate_port(config.cdp_port)
        if config.profile_dir:
            profile_dir = Path(config.profile_dir)
        elif self.storage_root is not None:
            safe = "".join(
                ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in config.account_id
            ).strip("_") or "default"
            profile_dir = self.storage_root / "profiles" / safe
            profile_dir.mkdir(parents=True, exist_ok=True)
        else:
            profile_dir = self.resolver.profile_dir_for_account(config.account_id)
        slot = WorkerSlotState(config=config, cdp_port=port, profile_dir=profile_dir)
        self.slots[config.account_id] = slot
        return slot

    async def _cdp_alive(self, slot: WorkerSlotState) -> bool:
        client = slot.cdp_client
        if client is None or slot.hibernated:
            return False
        if getattr(client, "closed", False) or getattr(client, "is_closed", False):
            return False
        ws = getattr(client, "_ws", None)
        if ws is not None and bool(getattr(ws, "closed", False)):
            return False
        try:
            await asyncio.wait_for(client.send("Browser.getVersion"), timeout=2.0)
            return True
        except Exception:  # noqa: BLE001 - any CDP liveness failure triggers cold reconnect
            return False

    async def _drop_stale_cdp(self, slot: WorkerSlotState) -> None:
        client = slot.cdp_client
        slot.cdp_client = None
        slot.tabs.clear()
        if client is not None:
            ws = getattr(client, "_ws", None)
            if ws is not None:
                with contextlib.suppress(Exception):
                    await ws.close()
            if hasattr(client, "_ws"):
                with contextlib.suppress(Exception):
                    client._ws = None
            if hasattr(client, "_target_sessions"):
                client._target_sessions.clear()
            if hasattr(client, "_default_session_id"):
                client._default_session_id = None

    async def ensure_started(self, account_id: str, *, visible: bool = False) -> WorkerSlotState:
        slot = self.slots[account_id]
        if slot.cdp_client is not None and not slot.hibernated:
            if await self._cdp_alive(slot):
                is_currently_visible = bool(
                    slot.visible or (slot.isolated_proc is not None and slot.isolated_proc.mode == "visible")
                )
                if (
                    not visible
                    and is_currently_visible
                    and not slot.needs_human
                    and self._cdp_factory is None
                    and self.isolator.supports_background_isolation()
                ):
                    return await self.switch_account_visibility(account_id, visible=False)
                slot.last_active_at = time.monotonic()
                return slot
            await self._drop_stale_cdp(slot)
            if self._cdp_factory is None and slot.isolated_proc is not None:
                with contextlib.suppress(Exception):
                    self.isolator.terminate(slot.isolated_proc)
                slot.isolated_proc = None
            slot.hibernated = True

        if self._cdp_factory is not None:
            client = await self._cdp_factory(slot)
        else:
            if not visible:
                await asyncio.to_thread(self.isolator.cleanup_profile_locks, slot.profile_dir)
            env_info = self.resolver.resolve()
            if env_info.binary is None:
                raise RuntimeError("No Chromium-based browser binary discovered.")
            flags = self.resolver.build_launch_flags(
                slot.profile_dir,
                slot.cdp_port,
                background_anti_occlusion=not visible,
            )
            slot.isolated_proc = self.isolator.launch(
                [env_info.binary.path, *flags],
                visible=visible,
                desktop_name=f"GemBridge_{slot.config.account_id}",
            )
            ws_url = await self._debugger_url_resolver(slot.cdp_port)
            client = CDPClient(ws_url)
            await client.connect()

        slot.cdp_client = client
        slot.hibernated = False
        slot.visible = visible
        slot.last_active_at = time.monotonic()
        page_sid = await client.ensure_page_session()
        await client.install_visibility_lock(session_id=page_sid)
        await install_auto_allow_via_cdp(client, self.app_names, session_id=page_sid)
        return slot

    async def switch_account_visibility(
        self,
        account_id: str,
        *,
        visible: bool,
        start_url: str = "https://gemini.google.com/app",
    ) -> WorkerSlotState:
        """Flush cookies via Browser.close and relaunch in visible or hidden isolated desktop."""
        slot = self.slots[account_id]
        old_client = slot.cdp_client
        old_proc = slot.isolated_proc
        graceful_cb = old_client.graceful_close if old_client is not None else None

        if not visible and old_client is not None:
            try:
                page_sid = await old_client.ensure_page_session()
                info = await self.resolver.probe_active_profile_via_cdp(old_client)
                if info.account_email:
                    slot.config.email = info.account_email
                if info.profile_path:
                    slot.config.profile_dir = info.profile_path
                caps = await old_client.discover_account_models(session_id=page_sid)
                if caps.account_email and not slot.config.email:
                    slot.config.email = caps.account_email
                if caps.models:
                    slot.capabilities = caps
            except (OSError, RuntimeError, ValueError):
                pass

        slot.tabs.clear()
        if self._cdp_factory is not None:
            if graceful_cb is not None:
                await graceful_cb()
            slot.cdp_client = await self._cdp_factory(slot)
        else:
            env_info = self.resolver.resolve()
            if env_info.binary is None:
                raise RuntimeError("No usable Chrome/Edge/Chromium/Brave browser was found.")
            flags = self.resolver.build_launch_flags(
                slot.profile_dir,
                slot.cdp_port,
                background_anti_occlusion=not visible,
                start_url=start_url,
            )
            slot.isolated_proc = await self.isolator.switch_visibility(
                old_proc,
                [env_info.binary.path, *flags],
                to_visible=visible,
                graceful_close=graceful_cb,
                desktop_name=f"GemBridge_{slot.config.account_id}",
            )
            ws_url = await self._debugger_url_resolver(slot.cdp_port)
            slot.cdp_client = CDPClient(ws_url)
            await slot.cdp_client.connect()

        slot.hibernated = False
        slot.visible = visible
        if not visible:
            slot.needs_human = False
        slot.last_active_at = time.monotonic()
        page_sid = await slot.cdp_client.ensure_page_session()
        if not visible:
            await slot.cdp_client.install_visibility_lock(session_id=page_sid)
            await install_auto_allow_via_cdp(slot.cdp_client, self.app_names, session_id=page_sid)
        return slot

    def record_tab_activity(
        self,
        account_id: str | None,
        project_id: str,
        *,
        tool_calls_delta: int = 0,
        task_completed: bool = False,
    ) -> None:
        """Accumulate per-tab tool/task counters used for context-rot rotation."""
        if not account_id:
            return
        slot = self.slots.get(account_id)
        if slot is None:
            return
        tab = slot.tabs.get(project_id)
        if tab is None:
            return
        tab.tool_calls += max(0, int(tool_calls_delta))
        if task_completed:
            tab.completed_tasks += 1

    def _has_other_running_for_project(self, account_id: str, project_id: str) -> bool:
        provider = self.running_task_provider
        if provider is None:
            return False
        try:
            running = provider()
        except Exception:  # noqa: BLE001 - provider failure must not block tab ops
            return False
        for t in running or []:
            if (
                getattr(t, "account_id", None) == account_id
                and getattr(t, "project_id", None) == project_id
                and getattr(t, "status", None) == "running"
            ):
                return True
        return False

    async def _attach_project_tab(
        self,
        slot: WorkerSlotState,
        target_id: str,
        account_id: str,
        project_id: str,
        chat_url: str,
    ) -> TabSession:
        assert slot.cdp_client is not None
        session_id = await slot.cdp_client.attach_to_target(target_id)
        await slot.cdp_client.install_visibility_lock(session_id=session_id)
        await install_auto_allow_via_cdp(slot.cdp_client, self.app_names, session_id=session_id)
        session = TabSession(
            account_id=account_id,
            project_id=project_id,
            target_id=target_id,
            chat_url=chat_url,
            session_id=session_id,
        )
        slot.tabs[project_id] = session
        slot.last_active_at = session.last_used_at
        return session

    async def ensure_project_tab(
        self,
        account_id: str,
        project_id: str,
        *,
        chat_url: str = "https://gemini.google.com/app",
    ) -> TabSession:
        """Reuse (account_id, project_id) persistent tab or rotate bloated tab."""
        slot = await self.ensure_started(account_id)
        assert slot.cdp_client is not None
        existing = slot.tabs.get(project_id)
        if existing is not None:
            alive = False
            try:
                targets = await slot.cdp_client.list_targets()
                live_ids = {
                    str(t.get("targetId"))
                    for t in targets
                    if isinstance(t, dict) and t.get("targetId")
                }
                alive = existing.target_id in live_ids
            except Exception:  # noqa: BLE001 - failed target listing -> rebuild tab cleanly
                alive = False
            if alive:
                should_rotate = (
                    existing.tool_calls >= self.max_tab_tool_calls
                    or existing.completed_tasks >= self.max_tab_tasks
                )
                if should_rotate and not self._has_other_running_for_project(account_id, project_id):
                    # Open replacement first so Chrome never drops its last open tab.
                    new_tid = await slot.cdp_client.create_tab(chat_url)
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.close_tab(existing.target_id)
                    slot.tabs.pop(project_id, None)
                    sessions = getattr(slot.cdp_client, "_target_sessions", None)
                    if isinstance(sessions, dict):
                        sessions.pop(existing.target_id, None)
                    if getattr(slot.cdp_client, "_default_session_id", None) == existing.session_id:
                        slot.cdp_client._default_session_id = None
                    return await self._attach_project_tab(
                        slot, new_tid, account_id, project_id, chat_url
                    )
                existing.last_used_at = time.monotonic()
                slot.last_active_at = existing.last_used_at
                return existing
            # Tab was manually closed (or session invalidated): drop stale cache and reopen.
            slot.tabs.pop(project_id, None)
            sessions = getattr(slot.cdp_client, "_target_sessions", None)
            if isinstance(sessions, dict):
                sessions.pop(existing.target_id, None)

        target_id = ""
        if not slot.tabs:
            targets = await slot.cdp_client.list_targets()
            initial_page = next(
                (
                    t
                    for t in targets
                    if t.get("type") == "page"
                    and t.get("targetId")
                    and "gemini.google.com" in str(t.get("url") or "").lower()
                ),
                None,
            )
            if initial_page is not None:
                target_id = str(initial_page["targetId"])
        if not target_id:
            target_id = await slot.cdp_client.create_tab(chat_url)
        return await self._attach_project_tab(slot, target_id, account_id, project_id, chat_url)

    def plan_parallel_fanout(
        self,
        project_id: str,
        tasks: list[TaskCapsule],
        *,
        use_git_worktrees: bool = True,
    ) -> list[FanoutAssignment]:
        """Fan out concurrent tasks on one project across distinct logged-in Gemini accounts."""
        eligible = [s for s in self.slots.values() if s.config.enabled and not s.needs_human]
        if not eligible:
            raise RuntimeError("No enabled, healthy Gemini account worker slots available.")
        assignments: list[FanoutAssignment] = []
        for idx, capsule in enumerate(tasks):
            slot = eligible[idx % len(eligible)]
            branch = (
                f"gembridge/{project_id}/{capsule.task_id}"
                if use_git_worktrees and len(tasks) > 1
                else None
            )
            capsule.account_id = slot.config.account_id
            assignments.append(
                FanoutAssignment(
                    task_id=capsule.task_id,
                    account_id=slot.config.account_id,
                    project_id=project_id,
                    worktree_branch=branch,
                )
            )
        return assignments

    async def dispatch_task(self, account_id: str, capsule: TaskCapsule) -> dict[str, Any]:
        """Select model/tier (Auto or Custom), ensure tab, and inject short Task Capsule trigger."""
        slot = await self.ensure_started(account_id)
        assert slot.cdp_client is not None
        tab = await self.ensure_project_tab(account_id, capsule.project_id)
        sid = tab.session_id
        await slot.cdp_client.wait_for_page_ready(session_id=sid)
        if await slot.cdp_client.check_needs_human_auth(session_id=sid):
            slot.needs_human = True
            capsule.status = "needs_human"
            return {"status": "needs_human", "account_id": account_id}

        slot.needs_human = False
        caps = await slot.cdp_client.discover_account_models(session_id=sid)
        slot.capabilities = caps
        if caps.account_email and not slot.config.email:
            slot.config.email = caps.account_email
        if caps.models:
            selection = classify_and_select_model(
                caps,
                mode=slot.config.model_mode,
                task_weight=capsule.task_weight,
                custom_model_label=slot.config.custom_model_label,
                custom_thinking_tier=slot.config.custom_thinking_tier,
            )
            await slot.cdp_client.select_model_and_tier(selection, session_id=sid)
            capsule.selected_model = selection.model_label
            capsule.selected_thinking_tier = selection.thinking_tier

        trigger = await slot.cdp_client.inject_task_trigger(
            capsule,
            app_name=self.app_names[0],
            session_id=sid,
        )
        slot.last_active_at = time.monotonic()
        return {
            "status": "dispatched",
            "account_id": account_id,
            "target_id": tab.target_id,
            "session_id": sid,
            "trigger": trigger,
            "model": capsule.selected_model,
            "thinking_tier": capsule.selected_thinking_tier,
        }

    async def hibernate_slot(self, account_id: str) -> None:
        slot = self.slots[account_id]
        if slot.cdp_client is not None:
            await slot.cdp_client.graceful_close()
            slot.cdp_client = None
        if slot.isolated_proc is not None:
            self.isolator.terminate(slot.isolated_proc)
            slot.isolated_proc = None
        slot.tabs.clear()
        slot.hibernated = True

    async def hibernate_idle(
        self,
        *,
        now: float | None = None,
        busy_accounts: set[str] | None = None,
    ) -> list[str]:
        """Gracefully hibernate idle browser slots down to 0 MB RAM (never busy accounts)."""
        current = now if now is not None else time.monotonic()
        hibernated_ids: list[str] = []
        for aid, slot in self.slots.items():
            if busy_accounts and aid in busy_accounts:
                continue
            if not slot.hibernated and (current - slot.last_active_at) >= self.idle_hibernate_s:
                await self.hibernate_slot(aid)
                hibernated_ids.append(aid)
        return hibernated_ids


class RalphLoopSupervisor:
    """Autonomous multi-turn mission supervisor with checkpointing and stuck-tab recovery."""

    def __init__(
        self,
        task_store: TaskRuntimeStore,
        *,
        stuck_timeout_s: float = 180.0,
        min_continue_cooldown_s: float = 60.0,
        dispatch_grace_s: float = 60.0,
    ) -> None:
        self.task_store = task_store
        self.stuck_timeout_s = max(1.0, float(stuck_timeout_s))
        self.min_continue_cooldown_s = max(0.0, float(min_continue_cooldown_s))
        self.dispatch_grace_s = max(0.0, float(dispatch_grace_s))
        self._generating_since: dict[str, float] = {}
        self._last_continue_at: dict[str, float] = {}
        self._dispatched_at: dict[str, float] = {}

    def note_dispatched(self, mission_or_task_id: str, *, at: float | None = None) -> None:
        """Record the monotonic dispatch timestamp so grace period suppresses early nudges."""
        ts = time.monotonic() if at is None else float(at)
        key = str(mission_or_task_id)
        rec = self.task_store.get_mission(key)
        if rec is None:
            rec = next(
                (m for m in self.task_store.list_missions() if m.task_id == key),
                None,
            )
        if rec is not None:
            key = rec.mission_id
        self._dispatched_at[key] = ts

    def _clear_trackers(self, mission_id: str) -> None:
        self._generating_since.pop(mission_id, None)
        self._last_continue_at.pop(mission_id, None)
        self._dispatched_at.pop(mission_id, None)

    async def step_mission(
        self,
        mission_id: str,
        cdp_client: CDPClient,
        *,
        generating_elapsed_s: float | None = None,
        session_id: str | None = None,
        last_tool_call_at: float | None = None,
        dispatched_at: float | None = None,
    ) -> MissionRecord:
        """Advance one supervision tick for a durable autonomous mission."""
        rec = self.task_store.get_mission(mission_id)
        if rec is None:
            raise KeyError(f"Unknown mission_id: {mission_id}")
        if rec.status in ("completed", "failed", "cancelled", "needs_human"):
            self._clear_trackers(mission_id)
            return rec

        if self.task_store.get_receipt(rec.task_id) is not None:
            rec.status = "completed"
            rec.checkpoints.append({"turn": rec.turn, "action": "receipt_found"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        if await cdp_client.check_needs_human_auth(session_id=session_id):
            rec.status = "needs_human"
            rec.checkpoints.append({"turn": rec.turn, "action": "paused_needs_human"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        if rec.turn >= rec.max_turns:
            rec.status = "failed"
            rec.checkpoints.append({"turn": rec.turn, "action": "max_turns_exceeded"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        is_gen = await cdp_client.is_generating(session_id=session_id)
        if is_gen:
            now = time.monotonic()
            started = self._generating_since.setdefault(mission_id, now)
            elapsed = generating_elapsed_s if generating_elapsed_s is not None else (now - started)
            if elapsed >= self.stuck_timeout_s:
                await cdp_client.reload_page(session_id=session_id)
                self._generating_since.pop(mission_id, None)
                rec.status = "running"
                rec.checkpoints.append({"turn": rec.turn, "action": "reloaded_stuck_tab"})
                self.task_store._persist_mission(rec)
            return rec

        self._generating_since.pop(mission_id, None)
        now = time.monotonic()
        disp_ts = dispatched_at if dispatched_at is not None else self._dispatched_at.get(mission_id)
        if disp_ts is not None and (now - float(disp_ts)) < self.dispatch_grace_s:
            # Inside post-dispatch grace window: never nudge or burn a turn.
            return rec

        if last_tool_call_at is not None:
            tool_idle_s = now - float(last_tool_call_at)
            active_window = max(self.min_continue_cooldown_s, self.dispatch_grace_s, 45.0)
            if 0 <= tool_idle_s < active_window:
                # Recent tool activity means the worker is actively executing.
                return rec

        last_cont = self._last_continue_at.get(mission_id)
        if last_cont is not None and (now - last_cont) < self.min_continue_cooldown_s:
            return rec

        rec.turn += 1
        rec.status = "running"
        ledger = self.task_store.get_existing_ledger(rec.task_id)
        changed_names = (
            [str(fc.path) for fc in ledger.changed_files()[:8]] if ledger is not None else []
        )
        changed_str = "、".join(changed_names) if changed_names else "暂无"
        prompt = (
            f"继续执行任务 #{rec.task_id}（当前已记录变更文件：{changed_str}）。"
            f"若上一轮因工具调用次数耗尽中断，请直接从剩余步骤继续，无需重复读取已改好的文件；"
            f"验证通过确认 exit_code=0 后调用 report_task_done(task_id='{rec.task_id}', status='completed')。"
        )
        sender = getattr(cdp_client, "send_continue_prompt", None) or getattr(
            cdp_client, "send_prompt_text", None
        )
        if sender is not None:
            await sender(prompt, session_id=session_id)
        self._last_continue_at[mission_id] = time.monotonic()
        rec.checkpoints.append({"turn": rec.turn, "action": "auto_continue_sent"})
        self.task_store._persist_mission(rec)
        return rec
