"""Regression tests for M27: chat GC throttling, google.com/sorry detection, and multi-hop failover."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from gembridge.backends import LocalBackend
from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.isolator import DesktopIsolator, IsolatedProcess
from gembridge.browser.pool import AccountSlotConfig, MultiAccountWorkerPool
from gembridge.core.models import WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub


def test_check_needs_human_auth_detects_google_sorry_and_chinese_challenge() -> None:
    captured: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured.append(str((params or {}).get("expression") or ""))
            return {"result": {"value": True}}
        return {}

    cdp = CDPClient("ws://127.0.0.1:9320/ws", command_handler=handler)
    assert asyncio.run(cdp.check_needs_human_auth()) is True
    expr = captured[-1]
    assert "google.com/sorry" in expr
    assert "/sorry/" in expr
    assert "recaptcha" in expr
    assert "异常流量" in expr
    assert "人机身份验证" in expr


async def test_scheduler_defaults_to_low_frequency_gc_and_disables_background_body_probe(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browsers")

    sched = BackgroundMissionScheduler(hub, pool)
    assert sched.chat_gc_interval_s == 600.0
    assert sched.chat_gc_batch_size == 3
    assert sched.chat_reconcile_interval_s == 3600.0
    assert sched.enable_body_probe_in_gc is False
    await be.close()


async def test_three_sorry_accounts_instant_failover_to_fourth_healthy_account(
    tmp_path: Path,
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    class _AccountCDP(CDPClient):
        def __init__(self, blocked: bool) -> None:
            super().__init__("ws://127.0.0.1:9320/ws")
            self._blocked = blocked

        async def create_tab(self, url: str = "https://gemini.google.com/app", *, background: bool = False) -> str:
            _ = (url, background)
            return "t-1"

        async def attach_to_target(self, target_id: str) -> str:
            _ = target_id
            return "sid-1"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-1"

        async def activate_target(self, target_id: str) -> None:
            _ = target_id

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 12.0
        ) -> bool:
            _ = (session_id, timeout_s)
            return True

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            _ = session_id
            return self._blocked

        async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
            _ = session_id
            return "ok@example.com"

        async def prepare_session_mode(
            self, *, execution_mode: str = "chat", session_id: str | None = None
        ) -> dict[str, Any]:
            _ = (execution_mode, session_id)
            return {"mode": execution_mode}

        async def select_highest_thinking_level(self, *, session_id: str | None = None) -> dict[str, Any]:
            _ = session_id
            return {"selected": True}

        async def inject_task_trigger(
            self, capsule: Any, *, app_name: str = "GemBridge", session_id: str | None = None
        ) -> str:
            _ = (app_name, session_id)
            return f"@GemBridge #{capsule.task_id}"

        async def is_generating(self, *, session_id: str | None = None) -> bool:
            _ = session_id
            return False

        async def list_targets(self) -> list[dict[str, Any]]:
            return [{"targetId": "t-1", "type": "page"}, {"targetId": "t-keep", "type": "page"}]

        async def close_tab(self, target_id: str) -> None:
            _ = target_id

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

    async def _factory(slot: Any) -> CDPClient:
        return _AccountCDP(blocked=slot.config.account_id in {"account-1", "account-2", "account-3"})

    pool = MultiAccountWorkerPool(cdp_factory=_factory, storage_root=tmp_path / "browsers")
    for idx in (1, 2, 3, 4):
        pool.register_account(
            AccountSlotConfig(
                account_id=f"account-{idx}",
                email=f"a{idx}@example.com",
                profile_dir=str(tmp_path / f"p{idx}"),
            )
        )

    sched = BackgroundMissionScheduler(hub, pool, chat_gc_interval_s=0.0)
    mission = hub.task_store.create_mission(instructions="verify multi-hop failover", backend_id="local")

    # Hop through blocked accounts until landing on healthy account-4 without any 90s timeout
    for _ in range(4):
        await sched.dispatch_pending()
        cap = hub.task_store.get_task(mission.task_id)
        assert cap is not None
        if cap.status == "dispatched" and cap.account_id == "account-4":
            break

    cap = hub.task_store.get_task(mission.task_id)
    assert cap is not None
    assert cap.status == "dispatched"
    assert cap.account_id == "account-4"
    for blocked_id in ("account-1", "account-2", "account-3"):
        s = pool.slots[blocked_id]
        assert s.needs_human is True
        assert "google.com/sorry" in (s.needs_human_reason or "")
        assert s.consecutive_unclaimed_handshakes == 0

    await be.close()


async def test_reclaim_to_background_resets_unclaimed_handshake_latch(tmp_path: Path) -> None:
    class _DummyIsolator(DesktopIsolator):
        async def switch_visibility(self, *args: Any, **kwargs: Any) -> IsolatedProcess:
            _ = (args, kwargs)
            return IsolatedProcess(pid=1234, mode="win_desktop", visible=False)

    class _HealthyCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9320/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-ok"

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def graceful_close(self) -> None:
            return None

    async def _factory(_slot: Any) -> CDPClient:
        return _HealthyCDP()

    pool = MultiAccountWorkerPool(
        isolator=_DummyIsolator(),
        cdp_factory=_factory,
        storage_root=tmp_path / "browsers",
    )
    slot = pool.register_account(
        AccountSlotConfig(account_id="account-1", email="a1@example.com", profile_dir=str(tmp_path / "p1"))
    )
    slot.needs_human = True
    slot.needs_human_reason = "GemBridge 连接器连续未响应"
    slot.consecutive_unclaimed_handshakes = 3

    updated = await pool.switch_account_visibility("account-1", visible=False)
    assert updated.needs_human is False
    assert updated.needs_human_reason is None
    assert updated.consecutive_unclaimed_handshakes == 0


async def test_passive_30min_sorry_cooldown_recheck_auto_recovers_only_temporary_sorry_accounts(
    tmp_path: Path, monkeypatch: Any
) -> None:
    ws_dir = tmp_path / "repo"
    ws_dir.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws_dir), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="k"), state_dir=tmp_path / "st")

    clock = [1000.0]
    monkeypatch.setattr("gembridge.gateway.scheduler.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("gembridge.browser.usage_ops.time.monotonic", lambda: clock[0])

    google_still_blocking = [True]

    class _PassiveRecheckCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9322/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-stale-sorry"

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 8.0
        ) -> bool:
            _ = (session_id, timeout_s)
            return True

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            _ = session_id
            # Even if old default tab is still parked on stale /sorry/ URL,
            # dedicated /usage check must decide whether Google has lifted the block!
            return True

        async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
            _ = session_id
            if google_still_blocking[0]:
                return {"ok": False, "reason": "unusual_traffic_challenge", "text": ""}
            return {
                "ok": True,
                "text": "Current usage\n5% used Resets at 8:35 PM\nWeekly limit\n40% used Resets Jan 4",
            }

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def graceful_close(self) -> None:
            return None

    async def _factory(_slot: Any) -> CDPClient:
        return _PassiveRecheckCDP()

    pool = MultiAccountWorkerPool(cdp_factory=_factory, storage_root=tmp_path / "browsers")
    s3 = pool.register_account(
        AccountSlotConfig(account_id="account-3", email="a3@example.com", profile_dir=str(tmp_path / "p3"))
    )
    s3.needs_human = True
    s3.needs_human_reason = "触发 Google 异常流量验证（google.com/sorry），请点击『进入该gemini主页』完成人工验证后收回后台。"
    s3.last_usage_check = 1000.0

    # Broken connector (consecutive_unclaimed_handshakes >= 2) must NEVER auto-clear!
    s_broken = pool.register_account(
        AccountSlotConfig(account_id="account-2", email="a2@example.com", profile_dir=str(tmp_path / "p2"))
    )
    s_broken.needs_human = True
    s_broken.needs_human_reason = "GemBridge 连接器连续未响应（get_pending_task 未被调用）"
    s_broken.consecutive_unclaimed_handshakes = 2
    s_broken.last_usage_check = 1000.0

    sched = BackgroundMissionScheduler(hub, pool, chat_gc_interval_s=0.0, sorry_recheck_interval_s=1800.0)
    assert sched.sorry_recheck_interval_s == 1800.0

    # 1) Inside 30-min cooldown (10 min elapsed): untouched, still needs_human
    clock[0] = 1600.0
    await sched.run_once()
    assert s3.needs_human is True

    # 2) At 30+ min while Google is still blocking: backs off cleanly for another 30 min
    clock[0] = 2850.0
    await sched.run_once()
    assert s3.needs_human is True
    assert s3.last_usage_check == 2850.0

    # 3) Google lifts temporary IP block; before next 30-min window -> still waits patiently
    google_still_blocking[0] = False
    clock[0] = 3500.0
    await sched.run_once()
    assert s3.needs_human is True

    # 4) Next 30-min window arrives -> passive /usage succeeds, account-3 auto-recovers!
    clock[0] = 4700.0
    await sched.run_once()
    assert s3.needs_human is False
    assert s3.needs_human_reason is None
    assert s3.usage is not None and s3.usage.ok is True
    assert s_broken.needs_human is True

    await be.close()


async def test_refresh_usage_auto_heals_closed_ws_and_crashed_browser_for_reserve_accounts(
    tmp_path: Path,
) -> None:
    from types import SimpleNamespace

    from gembridge.browser.usage import UsageSnapshot
    from gembridge.browser.usage_ops import refresh_usage, slot_is_usable

    class _FreshCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9320/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-fresh"

        async def wait_for_page_ready(
            self, *, session_id: str | None = None, timeout_s: float = 8.0
        ) -> bool:
            _ = (session_id, timeout_s)
            return True

        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            _ = session_id
            return False

        async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
            _ = session_id
            return "a1@example.com"

        async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
            _ = session_id
            return {
                "ok": True,
                "text": "Current usage\n1% used Resets at 12:28 PM\nWeekly limit\n20% used Resets Jan 6",
            }

        async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
            _ = session_id

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def graceful_close(self) -> None:
            return None

    factory_calls = [0]

    async def _factory(_slot: Any) -> CDPClient:
        factory_calls[0] += 1
        if factory_calls[0] == 1:
            # First ensure_live_cdp fails because old Chrome process on 9320 exited!
            raise ConnectionRefusedError("port 9320 closed")
        return _FreshCDP()

    pool = MultiAccountWorkerPool(cdp_factory=_factory, storage_root=tmp_path / "browsers")
    s1 = pool.register_account(
        AccountSlotConfig(
            account_id="account-1",
            email="a1@example.com",
            current_reserve_percent=10,
            weekly_reserve_percent=5,
            profile_dir=str(tmp_path / "p1"),
        )
    )
    # Simulate dead websockets v14+ connection (close_code=1000, state.name='CLOSED') while hibernated=False
    dead_client = CDPClient("ws://127.0.0.1:9320/ws")
    dead_client._ws = SimpleNamespace(close_code=1000, state=SimpleNamespace(name="CLOSED"))  # type: ignore[assignment]
    s1.cdp_client = dead_client
    s1.hibernated = False
    s1.usage = UsageSnapshot(
        current_usage="52% used",
        weekly_limit="88% used",
        fetched_at=1.0,  # >2 hours stale -> quota_blocked=True!
        ok=True,
    )
    assert slot_is_usable(s1) is False

    snap = await refresh_usage(pool, "account-1", wake_if_hibernated=True)
    assert snap.ok is True
    assert "1% used" in (snap.current_usage or "")
    assert slot_is_usable(s1) is True


def test_spawn_detached_ignores_windows_winerror32_when_rotating_open_log(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from types import SimpleNamespace

    from gembridge import runtime

    log_file = tmp_path / "logs" / "gembridge.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    log_file.write_bytes(b"x" * (runtime.LOG_MAX_BYTES + 128))

    orig_unlink = Path.unlink

    def _busy_unlink(self: Path, *args: Any, **kwargs: Any) -> None:
        if self == log_file:
            raise PermissionError(32, "The process cannot access the file because it is being used")
        orig_unlink(self, *args, **kwargs)

    spawned: list[list[str]] = []

    def _fake_popen(argv: list[str], **_kwargs: Any) -> Any:
        spawned.append(list(argv))
        return SimpleNamespace(pid=99999)

    monkeypatch.setattr(Path, "unlink", _busy_unlink)
    monkeypatch.setattr(runtime.subprocess, "Popen", _fake_popen)

    proc = runtime.spawn_detached(["python", "-V"], log_path=log_file, cwd=tmp_path)
    assert proc.pid == 99999
    assert spawned == [["python", "-V"]]


async def test_open_gemini_page_switches_hidden_awake_managed_slot_to_visible_instead_of_system_browser(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from gembridge.browser.gemini_link import open_gemini_page

    sys_browser_calls: list[str] = []
    monkeypatch.setattr(
        "gembridge.browser.gemini_link.webbrowser.open",
        lambda u: sys_browser_calls.append(u),
    )

    class _DummyIsolator(DesktopIsolator):
        async def switch_visibility(self, *args: Any, **kwargs: Any) -> IsolatedProcess:
            _ = (args, kwargs)
            return IsolatedProcess(pid=4321, mode="visible", visible=True)

    class _VisCDP(CDPClient):
        def __init__(self) -> None:
            super().__init__("ws://127.0.0.1:9322/ws")

        async def ensure_page_session(
            self, target_id: str | None = None, *, require_app_page: bool = False
        ) -> str | None:
            _ = (target_id, require_app_page)
            return "sid-vis"

        async def evaluate_js(self, expression: str, *, session_id: str | None = None) -> Any:
            _ = (expression, session_id)
            return "complete"

        async def send(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            _ = (args, kwargs)
            return {}

        async def graceful_close(self) -> None:
            return None

    async def _factory(_slot: Any) -> CDPClient:
        return _VisCDP()

    pool = MultiAccountWorkerPool(
        isolator=_DummyIsolator(),
        cdp_factory=_factory,
        storage_root=tmp_path / "browsers",
    )
    s3 = pool.register_account(
        AccountSlotConfig(account_id="account-3", email="a3@example.com", profile_dir=str(tmp_path / "p3"))
    )
    s3.cdp_client = _VisCDP()
    s3.hibernated = False
    s3.visible = False
    s3.needs_human = True

    res = await open_gemini_page(pool, "https://gemini.google.com/app", account_id="account-3")
    assert res["opened"] == "managed_profile"
    assert res["account_id"] == "account-3"
    assert s3.visible is True
    assert sys_browser_calls == []




