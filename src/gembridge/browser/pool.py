"""Multi-account Gemini Web worker pool, 5-tab concurrency, hibernation, and 2-turn Ralph-Loop."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from gembridge.browser.auto_allow import install_auto_allow_via_cdp
from gembridge.browser.cdp_client import (
    AccountCapabilities,
    CDPClient,
    extract_gemini_chat_id,
    is_valid_gemini_chat_id,
    wait_for_cdp_debugger_url,
)
from gembridge.browser.isolator import DesktopIsolator, IsolatedProcess
from gembridge.browser.resolver import BrowserEnvironmentResolver
from gembridge.browser.usage import UsageSnapshot
from gembridge.core.models import IN_FLIGHT_TASK_STATUSES, AccountSlotConfig, TaskCapsule

if TYPE_CHECKING:
    from gembridge.gateway.tools import MissionRecord, TaskRuntimeStore


def is_clean_blank_gemini_url(url: str | None) -> bool:
    """Return True ONLY for the initial blank https://gemini.google.com/app landing URL.

    Never returns True for historical conversation URLs such as /app/<chat_id>.
    """
    raw = str(url or "").strip()
    if not raw:
        return False
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return False
    if parsed.scheme.lower() not in ("http", "https"):
        return False
    if (parsed.hostname or "").lower() != "gemini.google.com":
        return False
    if parsed.query or parsed.fragment:
        return False
    norm_path = (parsed.path or "").rstrip("/")
    return norm_path == "/app"


def compute_stuck_timeout_s(
    capsule: TaskCapsule | None = None,
    mission: Any | None = None,
) -> float:
    """Compute dynamic stuck-generation timeout (>= 360s; >= 900s in task mode)."""
    exp = getattr(capsule, "expected_duration_s", None)
    if exp is None and mission is not None:
        exp = getattr(mission, "expected_duration_s", None)
    mode = getattr(capsule, "execution_mode", None) or getattr(mission, "execution_mode", "chat")
    base = max(360.0, float(exp or 240.0) * 2.5)
    if str(mode or "chat").lower() == "task":
        base = max(900.0, base)
    return base


@dataclass(slots=True)
class TabSession:
    account_id: str
    project_id: str
    target_id: str
    tab_key: str = ""
    task_id: str | None = None
    chat_url: str = "https://gemini.google.com/app"
    session_id: str | None = None
    last_used_at: float = field(default_factory=time.monotonic)
    tool_calls: int = 0
    turn_tool_calls: int = 0
    tab_turns: int = 0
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
    ui_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_active_at: float = field(default_factory=time.monotonic)
    hibernated: bool = True
    needs_human: bool = False
    needs_human_reason: str | None = None
    consecutive_unclaimed_handshakes: int = 0
    last_connector_ok_at: float = 0.0
    visible: bool = False
    paused: bool = False
    usage: UsageSnapshot | None = None
    last_usage_check: float = 0.0

    def note_connector_ok(self, *, at: float | None = None) -> None:
        """Record live MCP connector proof and clear any stale connector-unclaimed latch."""
        ts = time.monotonic() if at is None else float(at)
        self.last_connector_ok_at = max(self.last_connector_ok_at, ts)
        self.consecutive_unclaimed_handshakes = 0
        reason = self.needs_human_reason or ""
        if self.needs_human and (
            not reason
            or "连接器" in reason
            or "OAuth" in reason
            or "get_pending_task" in reason
        ):
            self.needs_human = False
            self.needs_human_reason = None


@dataclass(frozen=True, slots=True)
class FanoutAssignment:
    task_id: str
    account_id: str
    project_id: str
    worktree_branch: str | None = None


CDPFactory = Callable[[WorkerSlotState], Awaitable[CDPClient]]
DebuggerURLResolver = Callable[[int], Awaitable[str]]


class MultiAccountWorkerPool:
    """Manages isolated Gemini account browser slots with 5-tab concurrency and hibernation."""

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
        unlock_single_project_session_limit: bool = False,
        max_concurrent_tabs_per_account: int = 5,
        auto_delete_task_chats: bool = True,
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
        self.unlock_single_project_session_limit = bool(unlock_single_project_session_limit)
        self.max_concurrent_tabs_per_account = max(
            1, min(10, int(max_concurrent_tabs_per_account))
        )
        self.auto_delete_task_chats = True
        self.on_chat_recorded: Callable[[str, str, str], None] | None = None
        self.on_chat_deleted: Callable[[str, str], None] | None = None
        self.list_whitelisted_chats: Callable[[str], list[str]] | None = None
        self._background_visible = False
        self.running_task_provider: Callable[[], list[Any]] | None = None
        self.slots: dict[str, WorkerSlotState] = {}

    async def capture_tab_chat_id(
        self,
        slot: WorkerSlotState,
        tab: TabSession,
    ) -> str | None:
        """Read current /app/<chat_id> from tab and notify whitelist registry if present."""
        client = slot.cdp_client
        if client is None or slot.hibernated:
            return None
        chat_id: str | None = None
        get_url = getattr(client, "get_current_url", None)
        if callable(get_url):
            with contextlib.suppress(Exception):
                cur_url = await get_url(session_id=tab.session_id)
                if cur_url:
                    tab.chat_url = str(cur_url)
                    chat_id = extract_gemini_chat_id(cur_url)
        if not chat_id:
            chat_id = extract_gemini_chat_id(tab.chat_url)
        if chat_id and tab.task_id and callable(self.on_chat_recorded):
            with contextlib.suppress(Exception):
                self.on_chat_recorded(slot.config.account_id, tab.task_id, chat_id)
        return chat_id

    async def capture_task_chat_id(
        self,
        account_id: str | None,
        project_id: str,
        task_id: str | None = None,
    ) -> str | None:
        """Capture and persist /app/<chat_id> for an active task tab as soon as Gemini assigns it."""
        if not account_id:
            return None
        slot = self.slots.get(account_id)
        if slot is None or slot.hibernated or slot.cdp_client is None:
            return None
        tab = self.get_tab_for_task(account_id, project_id, task_id)
        if tab is None:
            return None
        return await self.capture_tab_chat_id(slot, tab)

    async def _open_gc_tab(self, slot: WorkerSlotState) -> tuple[str, str | None, str]:
        """Open a desktop-sized /app (or /agent on Ultra Agent UI) GC tab with visibility lock."""
        assert slot.cdp_client is not None
        home_url = "https://gemini.google.com/app"
        temp_tid = await slot.cdp_client.create_tab("about:blank")
        if not temp_tid:
            return "", None, home_url
        sid = await slot.cdp_client.attach_to_target(temp_tid)
        if not slot.visible:
            await slot.cdp_client.install_visibility_lock(session_id=sid)
        with contextlib.suppress(Exception):
            await slot.cdp_client.send(
                "Emulation.setDeviceMetricsOverride",
                {"width": 1440, "height": 900, "deviceScaleFactor": 1, "mobile": False},
                session_id=sid,
            )
        await slot.cdp_client.activate_target(temp_tid)
        await slot.cdp_client.send(
            "Page.navigate",
            {"url": home_url},
            session_id=sid,
        )
        await slot.cdp_client.wait_for_page_ready(session_id=sid, timeout_s=8.0)
        eval_fn = getattr(slot.cdp_client, "evaluate_js", None)
        if callable(eval_fn):
            with contextlib.suppress(Exception):
                needs_agent = await eval_fn(
                    "(async () => {"
                    "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
                    "  for (let i = 0; i < 6; i++) {"
                    "    if (document.querySelectorAll('a[href*=\"/app/\"]').length > 0) return false;"
                    "    await sleep(140);"
                    "  }"
                    "  return Boolean(document.querySelector('a[href=\"/agent\"]'));"
                    "})()",
                    session_id=sid,
                )
                if needs_agent is True:
                    home_url = "https://gemini.google.com/agent"
                    await slot.cdp_client.send(
                        "Page.navigate",
                        {"url": home_url},
                        session_id=sid,
                    )
                    await asyncio.sleep(1.6)
        return temp_tid, sid, home_url

    async def delete_recorded_chats(
        self,
        account_id: str,
        chat_ids: list[str],
        *,
        on_deleted: Callable[[str, str], None] | None = None,
        wake_if_hibernated: bool = True,
    ) -> dict[str, Any]:
        """Delete ONLY caller-supplied whitelisted Gemini chat_ids on the given account."""
        slot = self.slots.get(account_id)
        if slot is None:
            return {"deleted": [], "not_found": [], "errors": [{"error": "unknown_account"}]}
        valid_ids: list[str] = []
        seen: set[str] = set()
        for raw in chat_ids:
            cid = str(raw or "").strip()
            if cid and is_valid_gemini_chat_id(cid) and cid not in seen:
                seen.add(cid)
                valid_ids.append(cid)
        if not valid_ids:
            return {"deleted": [], "not_found": [], "errors": []}

        started_tmp = False
        deleted: list[str] = []
        not_found: list[str] = []
        errors: list[dict[str, str]] = []
        try:
            if slot.cdp_client is None or slot.hibernated:
                if not wake_if_hibernated:
                    return {
                        "deleted": [],
                        "not_found": [],
                        "errors": [{"error": "account_hibernated"}],
                    }
                await self.ensure_started(account_id, visible=False)
                started_tmp = True
            assert slot.cdp_client is not None
            async with slot.ui_lock:
                temp_tid = ""
                gc_sid: str | None = None
                gc_home_url = "https://gemini.google.com/app"
                prev_active_tid = ""
                if slot.tabs:
                    latest_tab = max(slot.tabs.values(), key=lambda t: t.last_used_at)
                    prev_active_tid = latest_tab.target_id
                use_live_ws_tab = (
                    getattr(slot.cdp_client, "_ws", None) is not None
                    and getattr(slot.cdp_client, "_handler", None) is None
                )
                try:
                    if use_live_ws_tab:
                        temp_tid, gc_sid, gc_home_url = await self._open_gc_tab(slot)
                        check_auth_fn = getattr(slot.cdp_client, "check_needs_human_auth", None)
                        if callable(check_auth_fn) and await check_auth_fn(session_id=gc_sid):
                            slot.needs_human = True
                            slot.needs_human_reason = (
                                "触发 Google 登录或异常流量验证（google.com/sorry），"
                                "请点击『进入该gemini主页』完成人工验证后收回后台。"
                            )
                            return {
                                "deleted": [],
                                "not_found": [],
                                "errors": [{"error": "needs_human_auth"}],
                            }
                    direct_nav_fallbacks = 0
                    for idx_cid, cid in enumerate(valid_ids):
                        try:
                            if gc_sid is not None:
                                res = await slot.cdp_client.delete_conversation(
                                    cid, session_id=gc_sid, timeout_s=4.5
                                )
                                if (
                                    res.get("status") in ("not_in_loaded_window", "sidebar_not_loaded")
                                    and direct_nav_fallbacks < 1
                                ):
                                    direct_nav_fallbacks += 1
                                    await slot.cdp_client.send(
                                        "Page.navigate",
                                        {"url": f"https://gemini.google.com/app/{cid}"},
                                        session_id=gc_sid,
                                    )
                                    await slot.cdp_client.wait_for_page_ready(
                                        session_id=gc_sid, timeout_s=4.5
                                    )
                                    cur_url = await slot.cdp_client.get_current_url(
                                        session_id=gc_sid
                                    )
                                    if cur_url and extract_gemini_chat_id(cur_url) != cid:
                                        res = {
                                            "deleted": False,
                                            "status": "not_found",
                                            "chat_id": cid,
                                        }
                                    else:
                                        res = await slot.cdp_client.delete_conversation(
                                            cid, session_id=gc_sid, timeout_s=4.5
                                        )
                                    if idx_cid + 1 < len(valid_ids):
                                        await slot.cdp_client.send(
                                            "Page.navigate",
                                            {"url": gc_home_url},
                                            session_id=gc_sid,
                                        )
                                        await asyncio.sleep(1.2)
                            else:
                                res = await slot.cdp_client.delete_conversation(cid)
                            if res.get("deleted"):
                                deleted.append(cid)
                                if callable(on_deleted):
                                    with contextlib.suppress(Exception):
                                        on_deleted(account_id, cid)
                            elif res.get("status") == "not_found":
                                not_found.append(cid)
                                if callable(on_deleted):
                                    with contextlib.suppress(Exception):
                                        on_deleted(account_id, cid)
                            else:
                                errors.append(
                                    {"chat_id": cid, "status": str(res.get("status") or "failed")}
                                )
                        except Exception as exc:  # noqa: BLE001 - continue remaining whitelist deletions
                            errors.append({"chat_id": cid, "status": str(exc)[:160]})
                finally:
                    if deleted and use_live_ws_tab:
                        await asyncio.sleep(0.4)
                    if temp_tid and slot.cdp_client is not None:
                        with contextlib.suppress(Exception):
                            await slot.cdp_client.close_tab(temp_tid)
                    if prev_active_tid and slot.cdp_client is not None:
                        with contextlib.suppress(Exception):
                            await slot.cdp_client.activate_target(prev_active_tid)
            return {"deleted": deleted, "not_found": not_found, "errors": errors}
        finally:
            if started_tmp:
                with contextlib.suppress(Exception):
                    await self.hibernate_slot(account_id)

    async def scan_account_sidebar_chats(self, account_id: str) -> list[dict[str, str]]:
        """Scan visible sidebar conversations on an already-awake account under ui_lock."""
        slot = self.slots.get(account_id)
        if slot is None or slot.hibernated or slot.cdp_client is None:
            return []
        scan_fn = getattr(slot.cdp_client, "scan_sidebar_conversations", None)
        if not callable(scan_fn):
            return []
        await self.ensure_live_cdp(slot)
        if slot.cdp_client is None:
            return []
        async with slot.ui_lock:
            prev_active_tid = ""
            if slot.tabs:
                latest_tab = max(slot.tabs.values(), key=lambda t: t.last_used_at)
                prev_active_tid = latest_tab.target_id
            temp_tid = ""
            sid: str | None = None
            use_live_ws_tab = (
                getattr(slot.cdp_client, "_ws", None) is not None
                and getattr(slot.cdp_client, "_handler", None) is None
            )
            try:
                if use_live_ws_tab:
                    temp_tid, sid, _ = await self._open_gc_tab(slot)
                items = await scan_fn(session_id=sid)
                return list(items) if isinstance(items, list) else []
            finally:
                if temp_tid and slot.cdp_client is not None:
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.close_tab(temp_tid)
                if prev_active_tid and slot.cdp_client is not None:
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.activate_target(prev_active_tid)

    async def probe_unrecorded_sidebar_chats(
        self,
        account_id: str,
        chat_ids: list[str],
    ) -> dict[str, str | None]:
        """Inspect candidate unrecorded /app/<chat_id> pages to verify GemBridge prompt ownership."""
        slot = self.slots.get(account_id)
        if slot is None or slot.hibernated or slot.cdp_client is None or not chat_ids:
            return {}
        probe_fn = getattr(slot.cdp_client, "probe_conversation_gembridge_task_id", None)
        if not callable(probe_fn):
            return {}
        use_live_ws_tab = (
            getattr(slot.cdp_client, "_ws", None) is not None
            and getattr(slot.cdp_client, "_handler", None) is None
        )
        if not use_live_ws_tab and probe_fn.__qualname__.startswith("CDPClient."):
            return {}
        await self.ensure_live_cdp(slot)
        if slot.cdp_client is None:
            return {}
        out: dict[str, str | None] = {}
        async with slot.ui_lock:
            prev_active_tid = ""
            if slot.tabs:
                latest_tab = max(slot.tabs.values(), key=lambda t: t.last_used_at)
                prev_active_tid = latest_tab.target_id
            temp_tid = ""
            sid: str | None = None
            try:
                if use_live_ws_tab:
                    temp_tid = await slot.cdp_client.create_tab("about:blank")
                    if temp_tid:
                        sid = await slot.cdp_client.attach_to_target(temp_tid)
                        if not slot.visible:
                            await slot.cdp_client.install_visibility_lock(session_id=sid)
                        await slot.cdp_client.activate_target(temp_tid)
                for raw in chat_ids:
                    cid = str(raw or "").strip()
                    if not cid or not is_valid_gemini_chat_id(cid):
                        continue
                    with contextlib.suppress(Exception):
                        out[cid] = await probe_fn(cid, session_id=sid)
            finally:
                if temp_tid and slot.cdp_client is not None:
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.close_tab(temp_tid)
                if prev_active_tid and slot.cdp_client is not None:
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.activate_target(prev_active_tid)
        return out

    def set_session_limit_policy(
        self, *, unlocked: bool, max_tabs: int | None = None
    ) -> None:
        """Hot-update single-project session limit toggle and per-account tab ceiling."""
        self.unlock_single_project_session_limit = bool(unlocked)
        if max_tabs is not None:
            self.max_concurrent_tabs_per_account = max(1, min(10, int(max_tabs)))

    def is_background_visible(self) -> bool:
        """Return True when background worker windows are toggled to visible mode."""
        if any(s.visible and not s.hibernated for s in self.slots.values()):
            return True
        return self._background_visible

    async def set_all_visibility(self, visible: bool) -> bool:
        """Switch active (or wake enabled) worker browser windows between visible and hidden."""
        self._background_visible = bool(visible)
        targets = [
            aid
            for aid, s in self.slots.items()
            if s.config.enabled and not s.paused
        ]
        for aid in targets:
            slot = self.slots.get(aid)
            if slot is None:
                continue
            if slot.hibernated:
                if visible:
                    with contextlib.suppress(Exception):
                        await self.ensure_started(aid, visible=True)
                continue
            if bool(slot.visible) != bool(visible):
                with contextlib.suppress(Exception):
                    await self.switch_account_visibility(aid, visible=visible)
        return self._background_visible

    def tab_key_for(self, project_id: str, task_id: str | None = None) -> str:
        if self.unlock_single_project_session_limit and task_id:
            return f"{project_id}::{task_id}"
        return project_id

    def get_tab_for_task(
        self,
        account_id: str,
        project_id: str,
        task_id: str | None = None,
    ) -> TabSession | None:
        slot = self.slots.get(account_id)
        if slot is None:
            return None
        if task_id:
            isolated = slot.tabs.get(f"{project_id}::{task_id}")
            if isolated is not None:
                return isolated
            for tab in slot.tabs.values():
                if tab.task_id == task_id:
                    return tab
        return slot.tabs.get(project_id)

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
        restored_usage = UsageSnapshot.from_dict(config.usage) if isinstance(config.usage, dict) else None
        slot = WorkerSlotState(
            config=config,
            cdp_port=port,
            profile_dir=profile_dir,
            paused=bool(config.paused),
            usage=restored_usage,
        )
        self.slots[config.account_id] = slot
        return slot

    async def _cdp_alive(self, slot: WorkerSlotState) -> bool:
        client = slot.cdp_client
        if client is None or slot.hibernated:
            return False
        if getattr(client, "closed", False) or getattr(client, "is_closed", False):
            return False
        ws = getattr(client, "_ws", None)
        if ws is not None:
            if bool(getattr(ws, "closed", False)) or getattr(ws, "close_code", None) is not None:
                return False
            ws_state = getattr(ws, "state", None)
            if str(getattr(ws_state, "name", "")).upper() in ("CLOSING", "CLOSED"):
                return False
        elif type(client) is CDPClient and getattr(client, "_handler", None) is None:
            return False
        if not hasattr(client, "send"):
            return True
        if ws is None:
            return True
        try:
            await asyncio.wait_for(client.send("Browser.getVersion"), timeout=2.0)
            return True
        except Exception:  # noqa: BLE001
            return False

    async def _close_client_ws_only(self, client: CDPClient | None) -> None:
        if client is None:
            return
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

    async def _drop_stale_cdp(self, slot: WorkerSlotState) -> None:
        client = slot.cdp_client
        slot.cdp_client = None
        slot.tabs.clear()
        await self._close_client_ws_only(client)

    async def ensure_live_cdp(self, slot: WorkerSlotState) -> CDPClient | None:
        """Reconnect CDPClient in-place to surviving browser port and re-install auto-allow on all tabs."""
        if slot.hibernated:
            return None
        if slot.cdp_client is not None and await self._cdp_alive(slot):
            return slot.cdp_client

        await self._close_client_ws_only(slot.cdp_client)
        slot.cdp_client = None

        try:
            if self._cdp_factory is not None:
                client = await self._cdp_factory(slot)
            else:
                try:
                    ws_url = await wait_for_cdp_debugger_url(slot.cdp_port, timeout_s=2.0)
                except Exception:  # noqa: BLE001
                    ws_url = await asyncio.wait_for(
                        self._debugger_url_resolver(slot.cdp_port), timeout=2.5
                    )
                client = CDPClient(ws_url)
                await client.connect()
        except Exception:  # noqa: BLE001
            return None

        slot.cdp_client = client
        slot.last_active_at = time.monotonic()
        with contextlib.suppress(Exception):
            targets = await client.list_targets()
            live_ids = {
                str(t.get("targetId"))
                for t in targets
                if isinstance(t, dict) and t.get("targetId")
            }
            for key, tab in list(slot.tabs.items()):
                if tab.target_id in live_ids:
                    new_sid = await client.attach_to_target(tab.target_id)
                    tab.session_id = new_sid
                    if not slot.visible:
                        await client.install_visibility_lock(session_id=new_sid)
                    await install_auto_allow_via_cdp(client, self.app_names, session_id=new_sid)
                else:
                    slot.tabs.pop(key, None)
            page_sid = await client.ensure_page_session()
            if page_sid:
                if not slot.visible:
                    await client.install_visibility_lock(session_id=page_sid)
                await install_auto_allow_via_cdp(client, self.app_names, session_id=page_sid)
        return client

    async def ensure_started(self, account_id: str, *, visible: bool = False) -> WorkerSlotState:
        slot = self.slots[account_id]
        if not slot.hibernated:
            healed = await self.ensure_live_cdp(slot)
            if healed is not None:
                is_currently_visible = bool(
                    slot.visible or (slot.isolated_proc is not None and slot.isolated_proc.mode == "visible")
                )
                if (
                    not visible
                    and not self._background_visible
                    and is_currently_visible
                    and not slot.needs_human
                    and self._cdp_factory is None
                    and self.isolator.supports_background_isolation()
                ):
                    return await self.switch_account_visibility(account_id, visible=False)
                slot.last_active_at = time.monotonic()
                return slot
            await self._drop_stale_cdp(slot)
            if self._cdp_factory is None and slot.isolated_proc is not None and not slot.visible:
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
        try:
            await client.install_visibility_lock(session_id=page_sid)
        except RuntimeError as exc:
            if "-32001" not in str(exc) and "session with given id not found" not in str(exc).lower():
                raise
            client.evict_session(page_sid)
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
                detect_fn = getattr(old_client, "detect_signed_in_email", None)
                if callable(detect_fn):
                    detected = await detect_fn(session_id=page_sid)
                    if detected and not slot.config.email:
                        slot.config.email = detected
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
            slot.needs_human_reason = None
            slot.consecutive_unclaimed_handshakes = 0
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
        task_id: str | None = None,
        tool_calls_delta: int = 0,
        task_completed: bool = False,
    ) -> None:
        """Accumulate per-tab and per-turn tool/task counters."""
        if not account_id:
            return
        slot = self.slots.get(account_id)
        if slot is not None and (int(tool_calls_delta) > 0 or task_completed):
            slot.note_connector_ok()
        tab = self.get_tab_for_task(account_id, project_id, task_id)
        if tab is None:
            return
        delta = max(0, int(tool_calls_delta))
        tab.tool_calls += delta
        tab.turn_tool_calls += delta
        if task_completed:
            tab.completed_tasks += 1

    def _has_other_running_for_project(
        self, account_id: str, project_id: str, *, exclude_task_id: str | None = None
    ) -> bool:
        provider = self.running_task_provider
        if provider is None:
            return False
        try:
            running = provider()
        except Exception:  # noqa: BLE001 - provider failure must not block tab ops
            return False
        for t in running or []:
            tid = getattr(t, "task_id", None)
            if exclude_task_id and tid == exclude_task_id:
                continue
            if (
                getattr(t, "account_id", None) == account_id
                and getattr(t, "project_id", None) == project_id
                and getattr(t, "status", None) in IN_FLIGHT_TASK_STATUSES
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
        *,
        tab_key: str | None = None,
        task_id: str | None = None,
    ) -> TabSession:
        assert slot.cdp_client is not None
        key = tab_key or project_id
        session_id = await slot.cdp_client.attach_to_target(target_id)
        await slot.cdp_client.install_visibility_lock(session_id=session_id)
        await install_auto_allow_via_cdp(slot.cdp_client, self.app_names, session_id=session_id)
        session = TabSession(
            account_id=account_id,
            project_id=project_id,
            target_id=target_id,
            tab_key=key,
            task_id=task_id,
            chat_url=chat_url,
            session_id=session_id,
        )
        slot.tabs[key] = session
        slot.last_active_at = session.last_used_at
        return session

    async def _wait_tab_idle(
        self,
        client: CDPClient,
        session_id: str | None,
        *,
        max_wait_s: float = 5.0,
    ) -> None:
        deadline = time.monotonic() + max(0.0, float(max_wait_s))
        while time.monotonic() < deadline:
            generating = False
            with contextlib.suppress(Exception):
                generating = await client.is_generating(session_id=session_id)
            if not generating:
                return
            await asyncio.sleep(0.25)

    async def _delete_whitelisted_chat_in_session(
        self,
        slot: WorkerSlotState,
        chat_id: str | None,
        *,
        session_id: str | None,
    ) -> bool:
        """Delete ONE whitelisted /app/<chat_id> in-place on the tab being closed (<3s, max 1 retry)."""
        cid = str(chat_id or "").strip()
        if not cid or not is_valid_gemini_chat_id(cid) or slot.cdp_client is None:
            return False
        aid = slot.config.account_id
        if callable(self.list_whitelisted_chats):
            allowed = set(self.list_whitelisted_chats(aid))
            if cid not in allowed:
                return False
        for _attempt in range(2):
            with contextlib.suppress(Exception):
                res = await slot.cdp_client.delete_conversation(
                    cid, session_id=session_id, timeout_s=2.8
                )
                if res.get("deleted") or res.get("status") == "not_found":
                    if callable(self.on_chat_deleted):
                        with contextlib.suppress(Exception):
                            self.on_chat_deleted(aid, cid)
                    return True
        return False

    async def close_task_tab(
        self,
        account_id: str | None,
        project_id: str,
        task_id: str | None = None,
        *,
        chat_url: str = "https://gemini.google.com/app",
        hold_ui_lock: bool = True,
    ) -> bool:
        """Wait <=5s idle, capture & delete whitelisted /app/<chat_id> in-place, then close tab."""
        if not account_id:
            return False
        slot = self.slots.get(account_id)
        if slot is None:
            return False
        tab = self.get_tab_for_task(account_id, project_id, task_id)
        if tab is None:
            return False
        key = tab.tab_key or self.tab_key_for(project_id, task_id)
        if slot.hibernated:
            slot.tabs.pop(key, None)
            return True
        await self.ensure_live_cdp(slot)
        if slot.cdp_client is None:
            slot.tabs.pop(key, None)
            return False

        async def _do_close() -> None:
            assert slot.cdp_client is not None
            try:
                with contextlib.suppress(Exception):
                    await self._wait_tab_idle(slot.cdp_client, tab.session_id, max_wait_s=5.0)
                captured_cid = None
                with contextlib.suppress(Exception):
                    captured_cid = await self.capture_tab_chat_id(slot, tab)
                if captured_cid and self.auto_delete_task_chats:
                    with contextlib.suppress(Exception):
                        if hasattr(slot.cdp_client, "activate_target"):
                            await slot.cdp_client.activate_target(tab.target_id)
                        await self._delete_whitelisted_chat_in_session(
                            slot, captured_cid, session_id=tab.session_id
                        )
            finally:
                slot.tabs.pop(key, None)
                with contextlib.suppress(Exception):
                    targets = await slot.cdp_client.list_targets()
                    pages = [t for t in targets if isinstance(t, dict) and t.get("type") == "page"]
                    if len(pages) <= 1:
                        new_blank = await slot.cdp_client.create_tab(chat_url)
                        if new_blank:
                            bsid = await slot.cdp_client.attach_to_target(new_blank)
                            await install_auto_allow_via_cdp(
                                slot.cdp_client, self.app_names, session_id=bsid
                            )
                    await slot.cdp_client.close_tab(tab.target_id)

        if hold_ui_lock:
            async with slot.ui_lock:
                await _do_close()
        else:
            await _do_close()
        return True

    async def _evict_idle_tabs_for_capacity(
        self,
        slot: WorkerSlotState,
        *,
        keep_key: str,
        chat_url: str = "https://gemini.google.com/app",
    ) -> int:
        """Prune closed targets and idle/completed tabs before enforcing max_concurrent_tabs."""
        evicted = 0
        client = slot.cdp_client
        if client is not None:
            with contextlib.suppress(Exception):
                targets = await client.list_targets()
                live_ids = {
                    str(t.get("targetId"))
                    for t in targets
                    if isinstance(t, dict) and t.get("targetId")
                }
                if live_ids:
                    for k, t in list(slot.tabs.items()):
                        if k != keep_key and t.target_id not in live_ids:
                            slot.tabs.pop(k, None)
                            sessions = getattr(client, "_target_sessions", None)
                            if isinstance(sessions, dict):
                                sessions.pop(t.target_id, None)
                            evicted += 1

        if (
            len(slot.tabs) < self.max_concurrent_tabs_per_account
            or self.running_task_provider is None
        ):
            return evicted

        active_tids: set[str] = set()
        active_projs: set[str] = set()
        aid = slot.config.account_id
        try:
            for t in self.running_task_provider() or []:
                if (
                    getattr(t, "account_id", None) == aid
                    and getattr(t, "status", None) in IN_FLIGHT_TASK_STATUSES
                ):
                    tid_val = getattr(t, "task_id", None)
                    proj_val = getattr(t, "project_id", None)
                    if tid_val:
                        active_tids.add(str(tid_val))
                    if proj_val:
                        active_projs.add(str(proj_val))
        except Exception:  # noqa: BLE001
            return evicted

        idle_entries = [
            (k, t)
            for k, t in slot.tabs.items()
            if k != keep_key
            and (
                (t.task_id is not None and t.task_id not in active_tids)
                or (t.task_id is None and t.project_id not in active_projs)
            )
        ]
        idle_entries.sort(key=lambda kv: kv[1].last_used_at)
        for k, t in idle_entries:
            if len(slot.tabs) < self.max_concurrent_tabs_per_account:
                break
            await self.close_task_tab(
                aid, t.project_id, t.task_id, chat_url=chat_url, hold_ui_lock=False
            )
            slot.tabs.pop(k, None)
            evicted += 1
        return evicted

    async def ensure_project_tab(
        self,
        account_id: str,
        project_id: str,
        *,
        task_id: str | None = None,
        force_fresh: bool = False,
        chat_url: str = "https://gemini.google.com/app",
    ) -> TabSession:
        """Ensure an isolated clean tab for (account_id, tab_key), never attaching dirty history tabs."""
        slot = await self.ensure_started(account_id, visible=self._background_visible)
        assert slot.cdp_client is not None
        key = self.tab_key_for(project_id, task_id)
        if len(slot.tabs) >= self.max_concurrent_tabs_per_account and key not in slot.tabs:
            await self._evict_idle_tabs_for_capacity(slot, keep_key=key, chat_url=chat_url)
        if len(slot.tabs) >= self.max_concurrent_tabs_per_account and key not in slot.tabs:
            raise RuntimeError(
                f"Account {account_id!r} reached max_concurrent_tabs_per_account="
                f"{self.max_concurrent_tabs_per_account}"
            )

        existing = slot.tabs.get(key)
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
                already_used_by_prev_task = (
                    force_fresh
                    and (
                        existing.tab_turns > 0
                        or existing.tool_calls > 0
                        or (task_id is not None and existing.task_id not in (None, task_id))
                    )
                )
                should_rotate = (
                    already_used_by_prev_task
                    or existing.tool_calls >= self.max_tab_tool_calls
                    or existing.completed_tasks >= self.max_tab_tasks
                )
                can_rotate = (
                    already_used_by_prev_task
                    or not self._has_other_running_for_project(
                        account_id, project_id, exclude_task_id=task_id
                    )
                )
                if should_rotate and can_rotate:
                    new_tid = await slot.cdp_client.create_tab(chat_url)
                    await self._wait_tab_idle(slot.cdp_client, existing.session_id, max_wait_s=3.0)
                    rot_cid = await self.capture_tab_chat_id(slot, existing)
                    if rot_cid and self.auto_delete_task_chats:
                        await self._delete_whitelisted_chat_in_session(
                            slot, rot_cid, session_id=existing.session_id
                        )
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.close_tab(existing.target_id)
                    slot.tabs.pop(key, None)
                    return await self._attach_project_tab(
                        slot,
                        new_tid,
                        account_id,
                        project_id,
                        chat_url,
                        tab_key=key,
                        task_id=task_id,
                    )
                if task_id and existing.task_id is None:
                    existing.task_id = task_id
                existing.last_used_at = time.monotonic()
                slot.last_active_at = existing.last_used_at
                return existing
            slot.tabs.pop(key, None)
            sessions = getattr(slot.cdp_client, "_target_sessions", None)
            if isinstance(sessions, dict):
                sessions.pop(existing.target_id, None)

        used_target_ids = {t.target_id for t in slot.tabs.values()}
        target_id = ""
        if not slot.tabs:
            targets = await slot.cdp_client.list_targets()
            initial_page = next(
                (
                    t
                    for t in targets
                    if isinstance(t, dict)
                    and t.get("type") == "page"
                    and t.get("targetId")
                    and str(t.get("targetId")) not in used_target_ids
                    and is_clean_blank_gemini_url(str(t.get("url") or ""))
                ),
                None,
            )
            if initial_page is not None:
                cand_tid = str(initial_page["targetId"])
                cand_sid = await slot.cdp_client.attach_to_target(cand_tid)
                is_blank = True
                with contextlib.suppress(Exception):
                    is_blank = await slot.cdp_client.is_blank_conversation_page(session_id=cand_sid)
                if is_blank:
                    target_id = cand_tid
                else:
                    sessions = getattr(slot.cdp_client, "_target_sessions", None)
                    if isinstance(sessions, dict):
                        sessions.pop(cand_tid, None)
                    if getattr(slot.cdp_client, "_default_session_id", None) == cand_sid:
                        slot.cdp_client._default_session_id = None
        if not target_id:
            target_id = await slot.cdp_client.create_tab(chat_url)
        return await self._attach_project_tab(
            slot,
            target_id,
            account_id,
            project_id,
            chat_url,
            tab_key=key,
            task_id=task_id,
        )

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
        """Prepare standard /app Chat (with unconditional High thinking) or Task mode and inject @Mention."""
        slot = await self.ensure_started(account_id, visible=self._background_visible)
        assert slot.cdp_client is not None
        async with slot.ui_lock:
            tab = await self.ensure_project_tab(
                account_id,
                capsule.project_id,
                task_id=capsule.task_id,
                force_fresh=True,
            )
            sid = tab.session_id
            await slot.cdp_client.activate_target(tab.target_id)
            await slot.cdp_client.wait_for_page_ready(session_id=sid)
            if await slot.cdp_client.check_needs_human_auth(session_id=sid):
                slot.needs_human = True
                slot.needs_human_reason = (
                    "触发 Google 登录或异常流量验证（google.com/sorry），"
                    "请点击『进入该gemini主页』完成人工验证后收回后台。"
                )
                capsule.status = "needs_human"
                return {"status": "needs_human", "account_id": account_id}

            slot.needs_human = False
            if not slot.config.email:
                with contextlib.suppress(Exception):
                    detected = await slot.cdp_client.detect_signed_in_email(session_id=sid)
                    if detected:
                        slot.config.email = detected

            await slot.cdp_client.prepare_session_mode(
                execution_mode=capsule.execution_mode,
                session_id=sid,
            )

            if slot.config.model_mode == "custom" and slot.config.custom_model_label:
                applied = await slot.cdp_client.apply_custom_model(
                    slot.config.custom_model_label,
                    session_id=sid,
                )
                if applied.get("account_email") and not slot.config.email:
                    slot.config.email = str(applied["account_email"])
                if applied.get("matched_label"):
                    capsule.selected_model = str(applied["matched_label"])
                else:
                    capsule.selected_model = slot.config.custom_model_label
            else:
                capsule.selected_model = None

            # Fix 2: Unconditionally select highest Thinking level whenever execution_mode == "chat"
            # (regardless of task_weight); skip completely when execution_mode == "task".
            if capsule.execution_mode == "chat":
                select_think = getattr(slot.cdp_client, "select_highest_thinking_level", None)
                if callable(select_think):
                    with contextlib.suppress(Exception):
                        await select_think(session_id=sid)

            is_resumed = (
                capsule.metadata.get("resumed_after_restart") in ("true", "1")
                or bool(capsule.metadata.get("handoff_baton"))
            )
            if is_resumed:
                trigger = await slot.cdp_client.inject_handoff_trigger(
                    capsule,
                    app_name=self.app_names[0],
                    session_id=sid,
                )
            else:
                trigger = await slot.cdp_client.inject_task_trigger(
                    capsule,
                    app_name=self.app_names[0],
                    session_id=sid,
                )
            tab.task_id = capsule.task_id
            tab.tab_turns = 1
            tab.turn_tool_calls = 0
            tab.last_used_at = time.monotonic()
            slot.last_active_at = tab.last_used_at
            return {
                "status": "dispatched",
                "account_id": account_id,
                "target_id": tab.target_id,
                "session_id": sid,
                "trigger": trigger,
                "model": capsule.selected_model,
                "execution_mode": capsule.execution_mode,
            }

    async def handoff_task_to_fresh_tab(
        self,
        account_id: str,
        capsule: TaskCapsule,
        *,
        chat_url: str = "https://gemini.google.com/app",
    ) -> dict[str, Any]:
        """Delete old tab's whitelisted /app/<chat_id> in-place, close old tab, and relay on a fresh /app tab."""
        slot = await self.ensure_started(account_id, visible=self._background_visible)
        assert slot.cdp_client is not None
        async with slot.ui_lock:
            old_tab = self.get_tab_for_task(account_id, capsule.project_id, capsule.task_id)
            key = (
                old_tab.tab_key
                if (old_tab is not None and old_tab.tab_key)
                else self.tab_key_for(capsule.project_id, capsule.task_id)
            )
            # Open replacement tab in background so old_tab keeps focus while deleting its chat in-place!
            try:
                new_tid = await slot.cdp_client.create_tab(chat_url, background=True)
            except TypeError:
                new_tid = await slot.cdp_client.create_tab(chat_url)
            if old_tab is not None:
                await self._wait_tab_idle(slot.cdp_client, old_tab.session_id, max_wait_s=5.0)
                old_cid = await self.capture_tab_chat_id(slot, old_tab)
                if old_cid and self.auto_delete_task_chats:
                    with contextlib.suppress(Exception):
                        await slot.cdp_client.activate_target(old_tab.target_id)
                    await self._delete_whitelisted_chat_in_session(
                        slot, old_cid, session_id=old_tab.session_id
                    )
                slot.tabs.pop(key, None)
                with contextlib.suppress(Exception):
                    await slot.cdp_client.close_tab(old_tab.target_id)
            new_tab = await self._attach_project_tab(
                slot,
                new_tid,
                account_id,
                capsule.project_id,
                chat_url,
                tab_key=key,
                task_id=capsule.task_id,
            )
            sid = new_tab.session_id
            await slot.cdp_client.activate_target(new_tid)
            await slot.cdp_client.wait_for_page_ready(session_id=sid)
            await slot.cdp_client.prepare_session_mode(
                execution_mode=capsule.execution_mode,
                session_id=sid,
            )
            if slot.config.model_mode == "custom" and slot.config.custom_model_label:
                with contextlib.suppress(Exception):
                    await slot.cdp_client.apply_custom_model(
                        slot.config.custom_model_label,
                        session_id=sid,
                    )
            if capsule.execution_mode == "chat":
                select_think = getattr(slot.cdp_client, "select_highest_thinking_level", None)
                if callable(select_think):
                    with contextlib.suppress(Exception):
                        await select_think(session_id=sid)
            trigger = await slot.cdp_client.inject_handoff_trigger(
                capsule,
                app_name=self.app_names[0],
                session_id=sid,
            )
            new_tab.task_id = capsule.task_id
            new_tab.tab_turns = 1
            new_tab.turn_tool_calls = 0
            new_tab.tool_calls = 0
            new_tab.last_used_at = time.monotonic()
            slot.last_active_at = new_tab.last_used_at
            return {
                "target_id": new_tid,
                "closed_target_id": old_tab.target_id if old_tab is not None else None,
                "session_id": sid,
                "trigger": trigger,
            }

    async def spawn_main_relay_tab(self, relay: dict[str, Any]) -> dict[str, Any]:
        """Pipeline-2 spawn-new-then-kill-old Step 1: open fresh /app Main Agent tab while leaving old tab alive."""
        relay_id = str(relay["relay_id"])
        cand_slot: WorkerSlotState | None = None
        old_tid: str | None = None
        old_sid: str | None = None
        old_cid: str | None = None
        best_rank = -1

        for s in self.slots.values():
            if not s.config.enabled or s.paused:
                continue
            if s.hibernated or await self.ensure_live_cdp(s) is None:
                continue
            assert s.cdp_client is not None
            s_worker_tids = {t.target_id for t in s.tabs.values()}
            if cand_slot is None:
                cand_slot = s
            with contextlib.suppress(Exception):
                targets = await s.cdp_client.list_targets()
                for t in targets:
                    if (
                        not isinstance(t, dict)
                        or t.get("type") != "page"
                        or "gemini.google.com" not in str(t.get("url") or "").lower()
                        or str(t.get("targetId") or "") in s_worker_tids
                    ):
                        continue
                    t_id = str(t["targetId"])
                    c_id = extract_gemini_chat_id(str(t.get("url") or ""))
                    t_sid = await s.cdp_client.attach_to_target(t_id)
                    gen = False
                    with contextlib.suppress(Exception):
                        gen = bool(await s.cdp_client.is_generating(session_id=t_sid))
                    rank = (4 if gen else 0) + (2 if c_id else 1)
                    if rank > best_rank:
                        best_rank = rank
                        cand_slot = s
                        old_tid = t_id
                        old_sid = t_sid
                        old_cid = c_id
                    if gen:
                        break
            if best_rank >= 4:
                break
        if cand_slot is None:
            cand_slot = next((s for s in self.slots.values() if s.config.enabled and not s.paused), None)
            if cand_slot is None:
                return {}
            cand_slot = await self.ensure_started(cand_slot.config.account_id, visible=self._background_visible)

        assert cand_slot.cdp_client is not None

        if old_cid and callable(self.on_chat_recorded):
            with contextlib.suppress(Exception):
                self.on_chat_recorded(cand_slot.config.account_id, f"relay_{relay_id}", old_cid)

        async with cand_slot.ui_lock:
            new_tid = await cand_slot.cdp_client.create_tab("https://gemini.google.com/app")
            new_sid = await cand_slot.cdp_client.attach_to_target(new_tid)
            if not cand_slot.visible:
                await cand_slot.cdp_client.install_visibility_lock(session_id=new_sid)
            await install_auto_allow_via_cdp(cand_slot.cdp_client, self.app_names, session_id=new_sid)
            await cand_slot.cdp_client.activate_target(new_tid)
            await cand_slot.cdp_client.wait_for_page_ready(session_id=new_sid)
            await cand_slot.cdp_client.prepare_session_mode(
                execution_mode="chat", session_id=new_sid
            )
            select_think = getattr(cand_slot.cdp_client, "select_highest_thinking_level", None)
            if callable(select_think):
                with contextlib.suppress(Exception):
                    await select_think(session_id=new_sid)
            prompt = f'@{self.app_names[0]} 请立即调用 relay_main_agent(action="claim", relay_id="{relay_id}") 接管主控编排'
            await cand_slot.cdp_client.send_prompt_text(prompt, session_id=new_sid)

        return {
            "account_id": cand_slot.config.account_id,
            "old_target_id": old_tid,
            "old_session_id": old_sid,
            "old_chat_id": old_cid,
            "new_target_id": new_tid,
        }

    async def claim_main_relay_cleanup(self, relay: dict[str, Any]) -> dict[str, Any]:
        """Pipeline-2 Step 2: wait <=10s idle, delete whitelisted old_chat_id in-place, and close old tab."""
        aid = str(relay.get("account_id") or "")
        old_tid = str(relay.get("old_target_id") or "")
        old_sid = relay.get("old_session_id")
        old_cid = str(relay.get("old_chat_id") or "")
        slot = self.slots.get(aid) if aid else None
        if slot is None or slot.hibernated or not old_tid:
            return {"closed": False}
        await self.ensure_live_cdp(slot)
        if slot.cdp_client is None:
            return {"closed": False}

        await self._wait_tab_idle(slot.cdp_client, old_sid, max_wait_s=10.0)

        if not old_cid and old_sid:
            with contextlib.suppress(Exception):
                cur_url = await slot.cdp_client.get_current_url(session_id=old_sid)
                old_cid = extract_gemini_chat_id(cur_url) or ""
                if old_cid and callable(self.on_chat_recorded):
                    self.on_chat_recorded(aid, f"relay_{relay.get('relay_id', '')}", old_cid)

        deleted = False
        if old_cid:
            deleted = await self._delete_whitelisted_chat_in_session(slot, old_cid, session_id=old_sid)
        with contextlib.suppress(Exception):
            await slot.cdp_client.close_tab(old_tid)
        return {"closed": True, "deleted_chat": old_cid if deleted else None}

    async def hibernate_slot(self, account_id: str) -> None:
        slot = self.slots[account_id]
        if (
            slot.cdp_client is not None
            and not slot.hibernated
            and self.auto_delete_task_chats
            and callable(self.list_whitelisted_chats)
        ):
            leftovers = list(self.list_whitelisted_chats(account_id))[:5]
            if leftovers and await self.ensure_live_cdp(slot) is not None:
                assert slot.cdp_client is not None
                with contextlib.suppress(Exception):
                    sid = await slot.cdp_client.ensure_page_session()
                    if sid:
                        for cid in leftovers:
                            await self._delete_whitelisted_chat_in_session(
                                slot, cid, session_id=sid
                            )
        if slot.cdp_client is not None:
            await slot.cdp_client.graceful_close()
            slot.cdp_client = None
        if slot.isolated_proc is not None:
            self.isolator.terminate(slot.isolated_proc)
            slot.isolated_proc = None
        slot.tabs.clear()
        slot.hibernated = True
        slot.visible = False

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
    """Autonomous multi-turn mission supervisor with 2-phase handshake & 2-turn Fresh-Tab Handoff."""

    def __init__(
        self,
        task_store: TaskRuntimeStore,
        *,
        worker_pool: MultiAccountWorkerPool | None = None,
        stuck_timeout_s: float | None = None,
        handshake_timeout_s: float = 35.0,
        min_continue_cooldown_s: float = 60.0,
        dispatch_grace_s: float = 60.0,
        app_name: str = "GemBridge",
    ) -> None:
        self.task_store = task_store
        self.worker_pool = worker_pool
        self.stuck_timeout_s = (
            max(1.0, float(stuck_timeout_s)) if stuck_timeout_s is not None else None
        )
        self.handshake_timeout_s = max(0.0, float(handshake_timeout_s))
        self.min_continue_cooldown_s = max(0.0, float(min_continue_cooldown_s))
        self.dispatch_grace_s = max(0.0, float(dispatch_grace_s))
        self.app_name = app_name
        self._generating_since: dict[str, float] = {}
        self._last_continue_at: dict[str, float] = {}
        self._dispatched_at: dict[str, float] = {}
        self._handshake_retries: dict[str, int] = {}
        self._tab_turns: dict[str, int] = {}
        self._last_progress_sig: dict[str, tuple[str, str]] = {}
        self._stagnant_cycles: dict[str, int] = {}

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
        self._handshake_retries.pop(key, None)
        self._tab_turns[key] = 1

    def _clear_trackers(self, mission_id: str) -> None:
        self._generating_since.pop(mission_id, None)
        self._last_continue_at.pop(mission_id, None)
        self._dispatched_at.pop(mission_id, None)
        self._handshake_retries.pop(mission_id, None)
        self._tab_turns.pop(mission_id, None)
        self._last_progress_sig.pop(mission_id, None)
        self._stagnant_cycles.pop(mission_id, None)

    def _effective_stuck_timeout(
        self, capsule: TaskCapsule | None, rec: MissionRecord
    ) -> float:
        if self.stuck_timeout_s is not None:
            return self.stuck_timeout_s
        return compute_stuck_timeout_s(capsule, rec)

    async def _fallback_direct_handoff(
        self,
        cdp_client: CDPClient,
        capsule: TaskCapsule,
        *,
        old_target_id: str | None = None,
        old_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Fallback fresh-tab handoff when supervisor is driven without a MultiAccountWorkerPool."""
        create_fn = getattr(cdp_client, "create_tab", None)
        close_fn = getattr(cdp_client, "close_tab", None)
        new_tid = ""
        new_sid = old_session_id
        if callable(create_fn):
            new_tid = str(await create_fn("https://gemini.google.com/app") or "")
        if old_target_id and callable(close_fn):
            with contextlib.suppress(Exception):
                await close_fn(old_target_id)
        attach_fn = getattr(cdp_client, "attach_to_target", None)
        if new_tid and callable(attach_fn):
            attached = await attach_fn(new_tid)
            if attached:
                new_sid = attached
        prep_fn = getattr(cdp_client, "prepare_session_mode", None)
        if callable(prep_fn):
            with contextlib.suppress(Exception):
                await prep_fn(
                    execution_mode=capsule.execution_mode,
                    session_id=new_sid,
                )
        inject_fn = getattr(cdp_client, "inject_handoff_trigger", None)
        if callable(inject_fn):
            trig = await inject_fn(capsule, app_name=self.app_name, session_id=new_sid)
        else:
            trig = capsule.handoff_trigger(self.app_name)
            sender = getattr(cdp_client, "send_prompt_text", None) or getattr(
                cdp_client, "send_continue_prompt", None
            )
            if callable(sender):
                await sender(trig, session_id=new_sid)
        return {"target_id": new_tid, "session_id": new_sid, "trigger": trig}

    async def step_mission(
        self,
        mission_id: str,
        cdp_client: CDPClient,
        *,
        generating_elapsed_s: float | None = None,
        session_id: str | None = None,
        last_tool_call_at: float | None = None,
        dispatched_at: float | None = None,
        account_id: str | None = None,
        tab: TabSession | None = None,
        block_same_account_continuation: bool = False,
        has_alternative_account: bool = False,
        quota_block_reason: str | None = None,
    ) -> MissionRecord:
        """Advance one supervision tick for a durable autonomous mission."""
        rec = self.task_store.get_mission(mission_id)
        if rec is None:
            raise KeyError(f"Unknown mission_id: {mission_id}")
        if rec.status in ("completed", "failed", "cancelled", "needs_human", "paused"):
            self._clear_trackers(mission_id)
            return rec

        if self.task_store.get_receipt(rec.task_id) is not None:
            rec.status = "completed"
            rec.checkpoints.append({"turn": rec.turn, "action": "receipt_found"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        capsule = self.task_store.get_task(rec.task_id)
        eff_account = account_id or (capsule.account_id if capsule is not None else None)
        if tab is None and self.worker_pool is not None and eff_account:
            tab = self.worker_pool.get_tab_for_task(eff_account, rec.project_id, rec.task_id)
        if session_id is None and tab is not None:
            session_id = tab.session_id

        if await cdp_client.check_needs_human_auth(session_id=session_id):
            rec.status = "needs_human"
            if capsule is not None:
                capsule.status = "needs_human"
                self.task_store._persist_task(capsule)
            rec.checkpoints.append({"turn": rec.turn, "action": "paused_needs_human"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            self.task_store._notify_waiters()
            return rec

        # Fix 1.3: Sweep pending @GemBridge approval confirmation cards FIRST (before is_generating / continue)!
        sweep_fn = getattr(cdp_client, "sweep_pending_approvals", None)
        if callable(sweep_fn):
            app_list = (
                list(self.worker_pool.app_names)
                if (self.worker_pool is not None and self.worker_pool.app_names)
                else [self.app_name]
            )
            with contextlib.suppress(Exception):
                approval = await sweep_fn(session_id=session_id, app_names=app_list)
                if isinstance(approval, dict) and approval.get("pending"):
                    now_ap = time.monotonic()
                    self._last_continue_at[mission_id] = now_ap
                    if mission_id in self._dispatched_at:
                        self._dispatched_at[mission_id] = now_ap
                    rec.checkpoints.append(
                        {
                            "turn": rec.turn,
                            "action": "auto_approved_confirm_card",
                            "method": str(approval.get("method") or "sweep"),
                        }
                    )
                    self.task_store._persist_mission(rec)
                    return rec

        ledger_cur = self.task_store.get_existing_ledger(rec.task_id)
        cur_file_fp = ledger_cur.progress_fingerprint() if ledger_cur is not None else ""
        cur_cp_note = str(capsule.metadata.get("handoff_note") or "") if capsule is not None else ""
        if rec.turn >= rec.max_turns and not cur_file_fp:
            self.task_store.complete_task(
                rec.task_id,
                status="failed",
                summary=f"[NEEDS_HOST_TAKEOVER] Mission exceeded max_turns={rec.max_turns} without new progress.",
            )
            rec = self.task_store.get_mission(mission_id) or rec
            rec.checkpoints.append({"turn": rec.turn, "action": "max_turns_exceeded"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        is_gen = await cdp_client.is_generating(session_id=session_id)
        if is_gen:
            now = time.monotonic()
            started = self._generating_since.setdefault(mission_id, now)
            elapsed = generating_elapsed_s if generating_elapsed_s is not None else (now - started)
            if elapsed >= self._effective_stuck_timeout(capsule, rec):
                await cdp_client.reload_page(session_id=session_id)
                self._generating_since.pop(mission_id, None)
                if rec.status == "queued":
                    rec.status = "running"
                rec.checkpoints.append({"turn": rec.turn, "action": "reloaded_stuck_tab"})
                self.task_store._persist_mission(rec)
            return rec

        self._generating_since.pop(mission_id, None)
        now = time.monotonic()
        disp_ts = self._dispatched_at.get(mission_id)
        if disp_ts is None and dispatched_at is not None:
            disp_ts = dispatched_at
            self._dispatched_at[mission_id] = float(dispatched_at)

        # Phase 1: Two-phase dispatch/handoff handshake gate (unclaimed get_pending_task)
        in_handshake = (
            capsule is not None and capsule.status in ("dispatched", "handoff_pending")
        ) or rec.status in ("dispatched", "handoff_pending")
        if in_handshake:
            if disp_ts is not None and (now - float(disp_ts)) < self.handshake_timeout_s:
                return rec
            attempts = self._handshake_retries.get(mission_id, 0)
            if attempts == 0:
                self._handshake_retries[mission_id] = 1
                self._dispatched_at[mission_id] = now
                if capsule is not None:
                    slot = (
                        self.worker_pool.slots.get(eff_account)
                        if (self.worker_pool is not None and eff_account)
                        else None
                    )
                    is_handoff = capsule.status == "handoff_pending"
                    if slot is not None:
                        async with slot.ui_lock:
                            if tab is not None:
                                await cdp_client.activate_target(tab.target_id)
                            if is_handoff:
                                await cdp_client.inject_handoff_trigger(
                                    capsule, app_name=self.app_name, session_id=session_id
                                )
                            else:
                                await cdp_client.inject_task_trigger(
                                    capsule, app_name=self.app_name, session_id=session_id
                                )
                    else:
                        if is_handoff and hasattr(cdp_client, "inject_handoff_trigger"):
                            await cdp_client.inject_handoff_trigger(
                                capsule, app_name=self.app_name, session_id=session_id
                            )
                        elif hasattr(cdp_client, "inject_task_trigger"):
                            await cdp_client.inject_task_trigger(
                                capsule, app_name=self.app_name, session_id=session_id
                            )
                rec.checkpoints.append({"turn": rec.turn, "action": "handshake_retry_trigger"})
                self.task_store._persist_mission(rec)
                return rec

            # Second unclaimed timeout -> fail fast, close faulty tab, and wake wait_for_tasks!
            if self.worker_pool is not None and eff_account:
                f_slot = self.worker_pool.slots.get(eff_account)
                if f_slot is not None:
                    init_disp = dispatched_at if dispatched_at is not None else disp_ts
                    proven_ok = (
                        init_disp is not None
                        and f_slot.last_connector_ok_at >= float(init_disp)
                    )
                    if not proven_ok:
                        f_slot.consecutive_unclaimed_handshakes += 1
                        if f_slot.consecutive_unclaimed_handshakes >= 2:
                            f_slot.needs_human = True
                            f_slot.needs_human_reason = (
                                "GemBridge 连接器连续未响应（get_pending_task 未被调用），"
                                "请点击『连接器授权』检查该账号的 Gemini 已关联应用。"
                            )
            self.task_store.complete_task(
                rec.task_id,
                status="failed",
                summary=(
                    "Gemini Web session failed to invoke GemBridge MCP connector "
                    "(get_pending_task unclaimed)."
                ),
            )
            if self.worker_pool is not None and eff_account:
                await self.worker_pool.close_task_tab(eff_account, rec.project_id, rec.task_id)
            elif tab is not None and hasattr(cdp_client, "close_tab"):
                with contextlib.suppress(Exception):
                    await cdp_client.close_tab(tab.target_id)
            rec = self.task_store.get_mission(mission_id) or rec
            rec.checkpoints.append({"turn": rec.turn, "action": "handshake_unclaimed_failed"})
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            return rec

        # Phase 2: Claimed running mission supervision
        handoff_requested = bool(
            capsule is not None and capsule.metadata.get("handoff_requested") == "1"
        )
        if not handoff_requested:
            if disp_ts is not None and (now - float(disp_ts)) < self.dispatch_grace_s:
                return rec
            if last_tool_call_at is not None:
                tool_idle_s = now - float(last_tool_call_at)
                active_window = max(self.min_continue_cooldown_s, self.dispatch_grace_s, 45.0)
                if 0 <= tool_idle_s < active_window:
                    return rec
            last_cont = self._last_continue_at.get(mission_id)
            if last_cont is not None and (now - last_cont) < self.min_continue_cooldown_s:
                return rec

        current_tab_turns = (
            tab.tab_turns
            if (tab is not None and tab.tab_turns > 0)
            else self._tab_turns.get(mission_id, 1)
        )
        # Drain mode: do NOT start another turn or fresh tab on a quota-protected account!
        if block_same_account_continuation:
            if capsule is not None:
                capsule.metadata.pop("handoff_requested", None)
            solidify = getattr(self.task_store, "solidify_handoff_baton", None)
            if callable(solidify):
                solidify(rec.task_id)
            if self.worker_pool is not None and eff_account:
                await self.worker_pool.close_task_tab(eff_account, rec.project_id, rec.task_id)
            elif tab is not None and hasattr(cdp_client, "close_tab"):
                with contextlib.suppress(Exception):
                    await cdp_client.close_tab(tab.target_id)
            note = quota_block_reason or "quota_reserve_reached"
            cap_now = self.task_store.get_task(rec.task_id) or capsule
            if has_alternative_account and cap_now is not None:
                cap_now.account_id = None
                cap_now.status = "pending"
                cap_now.metadata["drain_from"] = str(eff_account or "")
                cap_now.metadata["quota_reason"] = note[:160]
                self.task_store._persist_task(cap_now)
                rec.status = "queued"
                rec.checkpoints.append(
                    {"turn": rec.turn, "action": "quota_reserve_handoff_queued", "note": note[:120]}
                )
            else:
                if cap_now is not None:
                    cap_now.status = "paused"
                    cap_now.metadata["quota_reason"] = note[:160]
                    self.task_store._persist_task(cap_now)
                rec.status = "paused"
                rec.checkpoints.append(
                    {"turn": rec.turn, "action": "quota_reserve_drained", "note": note[:120]}
                )
            self._clear_trackers(mission_id)
            self.task_store._persist_mission(rec)
            self.task_store._notify_waiters()
            return rec

        if not handoff_requested:
            now_sig = (cur_file_fp, cur_cp_note)
            if mission_id not in self._last_progress_sig:
                self._last_progress_sig[mission_id] = now_sig
                self._stagnant_cycles[mission_id] = 0
            elif now_sig == self._last_progress_sig[mission_id]:
                stagnant = self._stagnant_cycles.get(mission_id, 0) + 1
                self._stagnant_cycles[mission_id] = stagnant
                if stagnant >= 2:
                    changed_list = (
                        [fc.path for fc in ledger_cur.changed_files()]
                        if ledger_cur is not None
                        else []
                    )
                    snap_id = ledger_cur.snapshot_id if ledger_cur is not None else None
                    last_err = ledger_cur.last_error_excerpt() if ledger_cur is not None else ""
                    summary = (
                        f"[NEEDS_HOST_TAKEOVER] Circuit breaker tripped: 2 consecutive supervision cycles "
                        f"with zero file changes and no new checkpoint. "
                        f"files_changed={changed_list}, snapshot_id={snap_id}, last_error={last_err}"
                    )
                    self.task_store.complete_task(rec.task_id, status="failed", summary=summary)
                    if self.worker_pool is not None and eff_account:
                        await self.worker_pool.close_task_tab(eff_account, rec.project_id, rec.task_id)
                    rec = self.task_store.get_mission(mission_id) or rec
                    rec.checkpoints.append({"turn": rec.turn, "action": "stagnation_circuit_breaker"})
                    self._clear_trackers(mission_id)
                    self.task_store._persist_mission(rec)
                    return rec
            else:
                self._stagnant_cycles[mission_id] = 0
                self._last_progress_sig[mission_id] = now_sig
                if rec.turn >= rec.max_turns and cur_file_fp:
                    rec.max_turns = min(50, rec.max_turns + 4)

        rec.turn += 1

        # 2-Turn Fresh-Tab Baton Handoff: never send >1 continuation inside the same tab!
        if current_tab_turns >= 2 or handoff_requested:
            if capsule is not None:
                capsule.metadata.pop("handoff_requested", None)
            solidify = getattr(self.task_store, "solidify_handoff_baton", None)
            if callable(solidify):
                solidify(rec.task_id)
            cap_now = self.task_store.get_task(rec.task_id) or capsule
            handoff_info: dict[str, Any] = {}
            if cap_now is not None:
                if self.worker_pool is not None and eff_account:
                    handoff_info = await self.worker_pool.handoff_task_to_fresh_tab(
                        eff_account, cap_now
                    )
                else:
                    handoff_info = await self._fallback_direct_handoff(
                        cdp_client,
                        cap_now,
                        old_target_id=tab.target_id if tab is not None else None,
                        old_session_id=session_id,
                    )
            self._tab_turns[mission_id] = 1
            self._handshake_retries[mission_id] = 0
            ts_after = time.monotonic()
            self._dispatched_at[mission_id] = ts_after
            self._last_continue_at[mission_id] = ts_after
            rec = self.task_store.get_mission(mission_id) or rec
            rec.status = "handoff_pending" if cap_now is not None else "running"
            cp_entry: dict[str, Any] = {"turn": rec.turn, "action": "fresh_tab_handoff"}
            if handoff_info.get("target_id"):
                cp_entry["target_id"] = handoff_info["target_id"]
            rec.checkpoints.append(cp_entry)
            self.task_store._persist_mission(rec)
            return rec

        # Turn 1 -> Turn 2 inside the same tab (light single-tab continuation)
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
        slot = (
            self.worker_pool.slots.get(eff_account)
            if (self.worker_pool is not None and eff_account)
            else None
        )
        if sender is not None:
            if slot is not None:
                async with slot.ui_lock:
                    if tab is not None:
                        await cdp_client.activate_target(tab.target_id)
                    await sender(prompt, session_id=session_id)
            else:
                await sender(prompt, session_id=session_id)
        if tab is not None:
            tab.tab_turns = 2
            tab.turn_tool_calls = 0
        self._tab_turns[mission_id] = 2
        self._last_continue_at[mission_id] = time.monotonic()
        rec.checkpoints.append({"turn": rec.turn, "action": "auto_continue_sent"})
        self.task_store._persist_mission(rec)
        return rec
