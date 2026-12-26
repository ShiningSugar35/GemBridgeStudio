"""Multi-account Gemini Web worker pool, tab multiplexing, hibernation, and Ralph-Loop."""

from __future__ import annotations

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
    ) -> None:
        self.resolver = resolver or BrowserEnvironmentResolver()
        self.isolator = isolator or DesktopIsolator()
        self._cdp_factory = cdp_factory
        self._debugger_url_resolver: DebuggerURLResolver = (
            debugger_url_resolver or wait_for_cdp_debugger_url
        )
        self.idle_hibernate_s = max(1.0, float(idle_hibernate_s))
        self.base_cdp_port = int(base_cdp_port)
        self.app_names = list(app_names or ["GemBridge"])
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
        profile_dir = (
            Path(config.profile_dir)
            if config.profile_dir
            else self.resolver.profile_dir_for_account(config.account_id)
        )
        slot = WorkerSlotState(config=config, cdp_port=port, profile_dir=profile_dir)
        self.slots[config.account_id] = slot
        return slot

    async def ensure_started(self, account_id: str, *, visible: bool = False) -> WorkerSlotState:
        slot = self.slots[account_id]
        if slot.cdp_client is not None and not slot.hibernated:
            slot.last_active_at = time.monotonic()
            return slot

        if self._cdp_factory is not None:
            client = await self._cdp_factory(slot)
        else:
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
        slot.needs_human = visible
        slot.last_active_at = time.monotonic()
        page_sid = await slot.cdp_client.ensure_page_session()
        if not visible:
            await slot.cdp_client.install_visibility_lock(session_id=page_sid)
            await install_auto_allow_via_cdp(slot.cdp_client, self.app_names, session_id=page_sid)
        return slot

    async def ensure_project_tab(
        self,
        account_id: str,
        project_id: str,
        *,
        chat_url: str = "https://gemini.google.com/app",
    ) -> TabSession:
        """Reuse (account_id, project_id) persistent tab or open another tab in SAME browser."""
        slot = await self.ensure_started(account_id)
        existing = slot.tabs.get(project_id)
        if existing is not None:
            existing.last_used_at = time.monotonic()
            slot.last_active_at = existing.last_used_at
            return existing

        assert slot.cdp_client is not None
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

    async def hibernate_idle(self, *, now: float | None = None) -> list[str]:
        """Gracefully hibernate idle browser slots down to 0 MB RAM."""
        current = now if now is not None else time.monotonic()
        hibernated_ids: list[str] = []
        for aid, slot in self.slots.items():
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
    ) -> None:
        self.task_store = task_store
        self.stuck_timeout_s = max(1.0, float(stuck_timeout_s))
        self._generating_since: dict[str, float] = {}

    async def step_mission(
        self,
        mission_id: str,
        cdp_client: CDPClient,
        *,
        generating_elapsed_s: float | None = None,
        session_id: str | None = None,
    ) -> MissionRecord:
        """Advance one supervision tick for a durable autonomous mission."""
        rec = self.task_store.get_mission(mission_id)
        if rec is None:
            raise KeyError(f"Unknown mission_id: {mission_id}")
        if rec.status in ("completed", "failed", "cancelled", "needs_human"):
            self._generating_since.pop(mission_id, None)
            return rec

        if self.task_store.get_receipt(rec.task_id) is not None:
            rec.status = "completed"
            rec.checkpoints.append({"turn": rec.turn, "action": "receipt_found"})
            self._generating_since.pop(mission_id, None)
            self.task_store._persist_mission(rec)
            return rec

        if await cdp_client.check_needs_human_auth(session_id=session_id):
            rec.status = "needs_human"
            rec.checkpoints.append({"turn": rec.turn, "action": "paused_needs_human"})
            self._generating_since.pop(mission_id, None)
            self.task_store._persist_mission(rec)
            return rec

        if rec.turn >= rec.max_turns:
            rec.status = "failed"
            rec.checkpoints.append({"turn": rec.turn, "action": "max_turns_exceeded"})
            self._generating_since.pop(mission_id, None)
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
        rec.turn += 1
        rec.status = "running"
        continue_capsule = TaskCapsule(
            task_id=rec.task_id,
            project_id=rec.project_id,
            backend_id=rec.backend_id,
            instructions="Continue mission and call report_task_done when verified.",
        )
        await cdp_client.inject_task_trigger(continue_capsule, session_id=session_id)
        rec.checkpoints.append({"turn": rec.turn, "action": "auto_continue_sent"})
        self.task_store._persist_mission(rec)
        return rec
