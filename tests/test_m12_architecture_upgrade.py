"""M12 verification suite covering Modules 1-6 architecture upgrades and concurrency fixes."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time as real_time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from gembridge import runtime
from gembridge.backends import LocalBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool
from gembridge.browser.pool import compute_stuck_timeout_s
from gembridge.core import AccountSlotConfig, AppConfig, WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub, create_app
from gembridge.gateway.catalog import HOST_ONLY_TOOLS, list_tools_for_scope
from gembridge.gateway.mcp_hub import FlightRecorder
from gembridge.gateway.scheduler import compute_base_supervise_interval_s
from gembridge.integrations import StdioHubBridge
from gembridge.paths import project_root
from gembridge.ui import STATIC_DIR, ConfigStore, build_full_app
from gembridge.ui.server import format_flight_log_item
from gembridge.ui.tray import GemBridgeTray, TrayActions


def _rpc(method: str, params: dict[str, Any] | None = None, req_id: int = 1) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


class _MockBrowserCDP:
    """Isolated per-account mock CDP handler tracking tabs, triggers, UI calls, and generation."""

    def __init__(
        self,
        *,
        models: list[str] | None = None,
        initial_targets: list[dict[str, Any]] | None = None,
    ) -> None:
        self.models = models if models is not None else ["Fast", "Helium", "4 Carbon"]
        self.targets: dict[str, dict[str, Any]] = {}
        for item in initial_targets or []:
            self.targets[item["targetId"]] = dict(item)
        self.tab_seq = 0
        self.created_tabs: list[str] = []
        self.closed_tabs: list[str] = []
        self.attached_targets: list[str] = []
        self.triggers: list[tuple[str | None, str]] = []
        self.continues: list[tuple[str | None, str]] = []
        self.selected_models: list[str] = []
        self.discover_calls = 0
        self.prepare_exprs: list[str] = []
        self.generating_by_session: dict[str, bool] = {}
        self.default_generating = False
        self.is_generating_calls = 0
        self.concurrent_ui_ops = 0
        self.max_concurrent_ui_ops = 0

    def make_client(self) -> CDPClient:
        return CDPClient("ws://127.0.0.1:9320/devtools/browser", command_handler=self._handle)

    async def _enter_ui(self) -> None:
        self.concurrent_ui_ops += 1
        self.max_concurrent_ui_ops = max(self.max_concurrent_ui_ops, self.concurrent_ui_ops)
        await asyncio.sleep(0.005)
        self.concurrent_ui_ops -= 1

    async def _handle(self, method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        p = params or {}
        if method == "Browser.getVersion":
            return {"product": "Chrome/137.0"}
        if method == "Target.getTargets":
            return {"targetInfos": list(self.targets.values())}
        if method == "Target.createTarget":
            self.tab_seq += 1
            tid = f"tab-{self.tab_seq}"
            url = str(p.get("url") or "https://gemini.google.com/app")
            self.targets[tid] = {"targetId": tid, "type": "page", "url": url}
            self.created_tabs.append(tid)
            return {"targetId": tid}
        if method == "Target.attachToTarget":
            tid = str(p.get("targetId") or "")
            self.attached_targets.append(tid)
            return {"sessionId": f"sid-{tid}"}
        if method == "Target.activateTarget":
            await self._enter_ui()
            return {}
        if method == "Target.closeTarget":
            tid = str(p.get("targetId") or "")
            self.closed_tabs.append(tid)
            self.targets.pop(tid, None)
            return {"success": True}
        if method == "Runtime.evaluate":
            return await self._handle_eval(p)
        return {}

    async def _handle_eval(self, p: dict[str, Any]) -> dict[str, Any]:
        expr = str(p.get("expression") or "")
        sid = p.get("sessionId")
        if "const wantMode =" in expr:
            await self._enter_ui()
            self.prepare_exprs.append(expr)
            return {"result": {"value": {"ok": True, "execution_mode": "chat", "mode_switched": False}}}
        if "data-model-option" in expr and "models" in expr:
            self.discover_calls += 1
            payload = {
                "models": [{"label": m} for m in self.models],
                "account_email": "worker@example.com",
            }
            return {"result": {"value": payload}}
        if "const targetModel =" in expr:
            await self._enter_ui()
            for m in self.models:
                if json.dumps(m) in expr:
                    self.selected_models.append(m)
                    return {"result": {"value": True}}
            return {"result": {"value": False}}
        if "const prefix = '@' + appName;" in expr:
            await self._enter_ui()
            trig = self._extract_json_const(expr, "const text = ")
            self.triggers.append((sid, trig))
            return {"result": {"value": True}}
        if "const text = " in expr and "sendBtn" in expr:
            txt = self._extract_json_const(expr, "const text = ")
            self.continues.append((sid, txt))
            return {"result": {"value": True}}
        if "data-generating" in expr:
            self.is_generating_calls += 1
            gen = self.generating_by_session.get(str(sid), self.default_generating)
            return {"result": {"value": gen}}
        if "accounts.google.com" in expr:
            return {"result": {"value": False}}
        return {"result": {"value": True}}

    @staticmethod
    def _extract_json_const(expr: str, marker: str) -> str:
        idx = expr.find(marker)
        if idx < 0:
            return ""
        rest = expr[idx + len(marker) :]
        val, _ = json.JSONDecoder().raw_decode(rest.lstrip())
        return str(val)


async def test_module1_session_limit_toggle_ui_and_5_concurrent_tabs_backfill(
    tmp_path: Path,
) -> None:
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    css = (STATIC_DIR / "styles.css").read_text(encoding="utf-8")
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert 'id="btn-toggle-session-limit"' in html
    assert "解除单项目单会话限制" in html
    assert "恢复单项目单会话限制" in js
    assert 'id="btn-copy-hub"' in html
    assert 'id="btn-rotate-key"' not in html
    assert ".btn.danger-solid" in css and "#dc2626" in css

    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    state_dir = tmp_path / "state"
    cfg_store = ConfigStore(state_dir)
    cfg_store.save(AppConfig(hub_key="m1-key"))
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="m1-key"), state_dir=state_dir)
    mock_cdp = _MockBrowserCDP()

    async def _factory(_slot: Any) -> CDPClient:
        return mock_cdp.make_client()

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        storage_root=tmp_path / "browser_storage",
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))
    sched = BackgroundMissionScheduler(hub, pool)
    app = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=pool,
        scheduler=sched,
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        ov0 = (await c.get("/api/overview")).json()
        assert ov0["unlock_single_project_session_limit"] is False
        assert ov0["max_concurrent_tabs_per_account"] == 5

        m_a = hub.task_store.create_mission(
            title="Task A", instructions="Do A", backend_id="local", project_id="same_proj"
        )
        m_b = hub.task_store.create_mission(
            title="Task B", instructions="Do B", backend_id="local", project_id="same_proj"
        )
        await sched.run_once()
        cap_a = hub.task_store.get_task(m_a.task_id)
        cap_b = hub.task_store.get_task(m_b.task_id)
        assert cap_a is not None and cap_a.status == "dispatched"
        assert cap_b is not None and cap_b.status == "pending"
        assert len(pool.slots["acct1"].tabs) == 1

        hub.task_store.complete_task(m_a.task_id, status="completed", summary="A done")
        hub.task_store.complete_task(m_b.task_id, status="cancelled", summary="cancel B")
        await pool.close_task_tab("acct1", "same_proj", m_a.task_id)

        tog = await c.post("/api/config/session-limit", json={"unlocked": True})
        assert tog.status_code == 200
        assert tog.json()["unlock_single_project_session_limit"] is True
        assert pool.unlock_single_project_session_limit is True
        assert cfg_store.load().unlock_single_project_session_limit is True

        burst = [
            hub.task_store.create_mission(
                title=f"Burst {i}",
                instructions=f"Step {i}",
                backend_id="local",
                project_id="same_proj",
            )
            for i in range(7)
        ]
        await sched.run_once()
        statuses = [hub.task_store.get_task(m.task_id).status for m in burst]
        assert statuses.count("dispatched") == 5
        assert statuses.count("pending") == 2
        slot_tabs = pool.slots["acct1"].tabs
        assert len(slot_tabs) == 5
        for m in burst[:5]:
            assert f"same_proj::{m.task_id}" in slot_tabs
        assert mock_cdp.max_concurrent_ui_ops == 1

        hub.task_store.complete_task(burst[0].task_id, status="completed", summary="0 done")
        await sched.run_once()
        assert f"same_proj::{burst[0].task_id}" not in pool.slots["acct1"].tabs
        assert hub.task_store.get_task(burst[5].task_id).status == "dispatched"
        assert f"same_proj::{burst[5].task_id}" in pool.slots["acct1"].tabs
        assert hub.task_store.get_task(burst[6].task_id).status == "pending"
        assert len(pool.slots["acct1"].tabs) == 5

        tog_off = await c.post("/api/config/session-limit", json={"unlocked": False})
        assert tog_off.status_code == 200
        assert tog_off.json()["unlock_single_project_session_limit"] is False
    await be.close()


async def test_module2_chat_temporary_mode_and_silent_custom_model_matching(
    tmp_path: Path,
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    state_dir = tmp_path / "state"
    cfg_store = ConfigStore(state_dir)
    cfg_store.save(AppConfig(hub_key="m2-key"))
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="m2-key"), state_dir=state_dir)
    mock_cdp = _MockBrowserCDP(models=["Fast", "Helium", "4 Carbon"])
    started_visibilities: list[bool] = []

    orig_ensure_started = MultiAccountWorkerPool.ensure_started

    async def _spy_ensure_started(
        self: MultiAccountWorkerPool, account_id: str, *, visible: bool = False
    ) -> Any:
        started_visibilities.append(visible)
        return await orig_ensure_started(self, account_id, visible=visible)

    async def _factory(_slot: Any) -> CDPClient:
        return mock_cdp.make_client()

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        storage_root=tmp_path / "browser_storage",
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))

    mission_chat = hub.task_store.create_mission(
        title="Chat Default", instructions="Run in chat", backend_id="local"
    )
    cap_chat = hub.task_store.get_task(mission_chat.task_id)
    assert cap_chat is not None and cap_chat.execution_mode == "chat"
    res_auto = await pool.dispatch_task("acct1", cap_chat)
    assert res_auto["model"] is None
    assert res_auto["execution_mode"] == "chat"
    assert mock_cdp.discover_calls == 0
    assert mock_cdp.selected_models == []
    assert mock_cdp.prepare_exprs
    assert 'const wantMode = "chat"' in mock_cdp.prepare_exprs[-1]
    assert "wantTemp" not in mock_cdp.prepare_exprs[-1]

    mission_task = hub.task_store.create_mission(
        title="Task Mode",
        instructions="Run in task",
        backend_id="local",
        execution_mode="task",
    )
    cap_task = hub.task_store.get_task(mission_task.task_id)
    assert cap_task is not None and cap_task.execution_mode == "task"
    await pool.dispatch_task("acct1", cap_task)
    assert 'const wantMode = "task"' in mock_cdp.prepare_exprs[-1]
    assert "wantTemp" not in mock_cdp.prepare_exprs[-1]

    app = build_full_app(
        hub,
        config_store=cfg_store,
        worker_pool=pool,
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    pool.ensure_started = _spy_ensure_started.__get__(pool, MultiAccountWorkerPool)  # type: ignore[method-assign]

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        for invalid in ("Gemini Pro!", "模型1", "he-lium", ""):
            r_bad = await c.post(
                "/api/accounts/acct1/model-mode",
                json={"model_mode": "custom", "custom_model_label": invalid},
            )
            assert r_bad.status_code in (400, 422), invalid

        for raw, expected in (
            ("helium", "Helium"),
            ("HELIUM", "Helium"),
            ("Carbon", "4 Carbon"),
            ("4carbon", "4 Carbon"),
        ):
            r_ok = await c.post(
                "/api/accounts/acct1/model-mode",
                json={"model_mode": "custom", "custom_model_label": raw},
            )
            assert r_ok.status_code == 200, raw
            body = r_ok.json()
            assert body["matched_model"] == expected
            assert f"已应用模型：{expected}" in body["message"]

        assert started_visibilities and all(v is False for v in started_visibilities)

        r_miss = await c.post(
            "/api/accounts/acct1/model-mode",
            json={"model_mode": "custom", "custom_model_label": "UnknownModel9"},
        )
        assert r_miss.status_code == 400
        assert "Helium" in str(r_miss.json()["detail"])
        assert pool.slots["acct1"].config.custom_model_label == "4 Carbon"
        assert cfg_store.load().accounts[0].custom_model_label == "4 Carbon"
    await be.close()


async def test_module3_worker_slimming_batch_ops_hydration_and_2turn_fresh_tab_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "a.py").write_text("def greet():\n    return 'hi'\n", encoding="utf-8")
    (ws / "b.py").write_text("MAGIC_TOKEN_XYZ = 99\n", encoding="utf-8")

    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="h-key", worker_keys={"acct1": "w-key"})
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")
    app = create_app(hub)

    worker_names = {t["name"] for t in list_tools_for_scope("worker")}
    pub_names = {t["name"] for t in list_tools_for_scope("hub", is_public_alias=True)}
    for hidden_name in HOST_ONLY_TOOLS:
        assert hidden_name not in worker_names
        assert hidden_name not in pub_names
    assert "batch_workspace_ops" in worker_names
    assert "save_task_checkpoint" in worker_names

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        batch_r = await c.post(
            "/mcp/worker-acct1/w-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "batch_workspace_ops",
                    "arguments": {
                        "max_bytes": 8192,
                        "ops": [
                            {"op": "list_tree", "path": ".", "max_depth": 2},
                            {"op": "search_code", "query": "MAGIC_TOKEN_XYZ", "path": "."},
                            {"op": "read_file", "path": "a.py", "start_line": 1, "end_line": 5},
                        ],
                    },
                },
            ),
        )
        batch_out = batch_r.json()["result"]["structuredContent"]
        assert batch_out["count"] == 3
        assert batch_out["results"][1]["ok"] is True
        assert "def greet" in batch_out["results"][2]["result"]["content"]

        mission = hub.task_store.create_mission(
            title="Hydrated Task",
            instructions="Update greet() and test",
            backend_id="local",
            context_files=["a.py"],
        )
        hub.task_store.mark_dispatched(mission.task_id, account_id="acct1")
        claim_r = await c.post(
            "/mcp/worker-acct1/w-key",
            headers={"Mcp-Session-Id": "sess-m3-1"},
            json=_rpc(
                "tools/call",
                {"name": "get_pending_task", "arguments": {"task_id": mission.task_id}},
            ),
        )
        claimed = claim_r.json()["result"]["structuredContent"]
        assert claimed["has_task"] is True
        assert "batch_workspace_ops" in claimed["task"]["execution_hint"]
        assert claimed["task"]["context_snippets"][0]["path"] == "a.py"
        assert "def greet" in claimed["task"]["context_snippets"][0]["content"]

        new_code = "def greet():\n    return 'hello'\n"
        await c.post(
            "/mcp/worker-acct1/w-key",
            headers={"Mcp-Session-Id": "sess-m3-1"},
            json=_rpc(
                "tools/call",
                {
                    "name": "apply_changeset",
                    "arguments": {
                        "operations": [{"op": "write", "path": "a.py", "content": new_code}],
                        "note": "updated greet",
                    },
                },
            ),
        )
        cp_r = await c.post(
            "/mcp/worker-acct1/w-key",
            headers={"Mcp-Session-Id": "sess-m3-1"},
            json=_rpc(
                "tools/call",
                {
                    "name": "save_task_checkpoint",
                    "arguments": {
                        "task_id": mission.task_id,
                        "next_steps": "Run pytest on tests/test_greet.py and call report_task_done.",
                    },
                },
            ),
        )
        assert cp_r.json()["result"]["structuredContent"]["ok"] is True

    base_t = real_time.monotonic() + 200.0
    clock = [base_t]
    fake_time = SimpleNamespace(monotonic=lambda: clock[0])
    monkeypatch.setattr("gembridge.browser.pool.time", fake_time)
    monkeypatch.setattr("gembridge.gateway.scheduler.time", fake_time)
    monkeypatch.setattr("gembridge.gateway.tools.time", fake_time)
    mock_cdp = _MockBrowserCDP()

    async def _factory(_slot: Any) -> CDPClient:
        return mock_cdp.make_client()

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        storage_root=tmp_path / "browser_storage",
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))

    tab0 = await pool.ensure_project_tab("acct1", "default", task_id=mission.task_id)
    tab0.tab_turns = 1
    old_target_id = tab0.target_id

    sched = BackgroundMissionScheduler(hub, pool)
    sched.supervisor.note_dispatched(mission.task_id, at=base_t - 100.0)
    sched._next_check_at[mission.task_id] = base_t - 1.0

    await sched.run_once(force_supervise=True)
    assert len(mock_cdp.continues) == 1
    assert tab0.tab_turns == 2
    assert old_target_id not in mock_cdp.closed_tabs

    clock[0] = base_t + 100.0
    sched._next_check_at[mission.task_id] = base_t + 99.0
    await sched.run_once(force_supervise=True)
    assert old_target_id in mock_cdp.closed_tabs
    new_tab = pool.get_tab_for_task("acct1", "default", mission.task_id)
    assert new_tab is not None and new_tab.target_id != old_target_id
    assert new_tab.tab_turns == 1
    assert any("接力继续任务" in trig and mission.task_id in trig for _, trig in mock_cdp.triggers)
    m_after = hub.task_store.get_mission(mission.mission_id)
    assert m_after is not None
    assert any(cp.get("action") == "fresh_tab_handoff" for cp in m_after.checkpoints)

    baton_claim = await hub.dispatcher.call_tool(
        "get_pending_task",
        {"task_id": mission.task_id, "claim": True},
        worker_slot="acct1",
        mcp_session_id="sess-m3-fresh-tab",
    )
    assert baton_claim["has_task"] is True
    t_payload = baton_claim["task"]
    assert "handoff_baton" in t_payload
    baton = t_payload["handoff_baton"]
    baton_bytes = json.dumps(baton, ensure_ascii=True).encode("utf-8")
    assert len(baton_bytes) <= 2048
    baton_note = baton.get("handoff_note") or t_payload.get("metadata", {}).get("handoff_note", "")
    assert "Run pytest on tests/test_greet.py" in baton_note
    changed_list = baton.get("changed_files") or baton.get("modified_files") or []
    assert any("a.py" in item["path"] for item in changed_list)

    # Voluntary report_task_done(status='paused') schedules fast ~8s relay without 150s+ heartbeat delay
    pause_res = await hub.dispatcher.call_tool(
        "report_task_done",
        {"task_id": mission.task_id, "status": "paused", "summary": "Voluntary relay before budget limit"},
        worker_slot="acct1",
        mcp_session_id="sess-m3-fresh-tab",
    )
    assert pause_res["status"] == "handoff_scheduled"
    due_fast = sched.next_check_at_for(mission.task_id)
    assert due_fast is not None and (due_fast - clock[0]) <= 10.0
    tab_gen2 = pool.get_tab_for_task("acct1", "default", mission.task_id)
    assert tab_gen2 is not None
    gen2_target_id = tab_gen2.target_id
    clock[0] += 9.0
    await sched.run_once()
    assert gen2_target_id in mock_cdp.closed_tabs
    assert hub.task_store.get_task(mission.task_id).status == "handoff_pending"
    await be.close()


async def test_module4_adaptive_timer_wake_race_dirty_tab_session_affinity_and_handshake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    for idx in range(5):
        (ws / f"f{idx}.txt").write_text(f"init-{idx}\n", encoding="utf-8")

    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="m4-hub", worker_keys={"acct1": "m4-wk"})
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")

    mock_cdp = _MockBrowserCDP(
        initial_targets=[
            {
                "targetId": "dirty-history-tab",
                "type": "page",
                "url": "https://gemini.google.com/app/9876543210abcdef",
            }
        ]
    )

    async def _factory(_slot: Any) -> CDPClient:
        return mock_cdp.make_client()

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory,
        unlock_single_project_session_limit=True,
        max_concurrent_tabs_per_account=5,
        storage_root=tmp_path / "browser_storage",
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))

    clock = [real_time.monotonic() + 500.0]
    fake_time = SimpleNamespace(monotonic=lambda: clock[0])
    monkeypatch.setattr("gembridge.gateway.scheduler.time", fake_time)
    monkeypatch.setattr("gembridge.browser.pool.time", fake_time)
    monkeypatch.setattr("gembridge.gateway.tools.time", fake_time)
    sched = BackgroundMissionScheduler(hub, pool, supervise_interval_s=75.0)

    m_long = hub.task_store.create_mission(
        title="Long Build",
        instructions="Compile & test",
        backend_id="local",
        expected_duration_s=400.0,
        execution_mode="task",
    )
    cap_long = hub.task_store.get_task(m_long.task_id)
    assert cap_long is not None
    cap_long.status = "running"
    assert compute_base_supervise_interval_s(cap_long, m_long) == 200.0
    assert compute_stuck_timeout_s(cap_long, m_long) == 1000.0

    m_short = hub.task_store.create_mission(
        title="Fast Check",
        instructions="Quick check",
        backend_id="local",
        expected_duration_s=60.0,
    )
    cap_short = hub.task_store.get_task(m_short.task_id)
    assert cap_short is not None
    cap_short.status = "running"
    assert compute_base_supervise_interval_s(cap_short, m_short) >= 60.0
    hub.task_store.cancel_task(m_long.task_id)
    hub.task_store.cancel_task(m_short.task_id)

    woke_during_run = False
    orig_run_once = sched.run_once
    sched._loop = asyncio.get_running_loop()
    sched._wake_event = asyncio.Event()
    sched._stop_flag = False

    async def _hooked_run_once() -> dict[str, Any]:
        nonlocal woke_during_run
        res = await orig_run_once()
        if not woke_during_run:
            woke_during_run = True
            sched._wake_event.set()
        else:
            sched._stop_flag = True
            sched._wake_event.set()
        return res

    monkeypatch.setattr(sched, "run_once", _hooked_run_once)
    sched._wake_event.set()
    await asyncio.wait_for(sched._run_loop(), timeout=1.0)
    sched._stop_flag = False
    monkeypatch.setattr(sched, "run_once", orig_run_once)

    missions = [
        hub.task_store.create_mission(
            title=f"Worker {i}",
            instructions=f"Edit f{i}.txt",
            backend_id="local",
            project_id="conc",
        )
        for i in range(5)
    ]
    await sched.run_once()
    assert "dirty-history-tab" not in mock_cdp.attached_targets

    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "state"),
        worker_pool=pool,
        scheduler=sched,
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        for i, m in enumerate(missions):
            r_claim = await c.post(
                "/mcp/worker-acct1/m4-wk",
                headers={"Mcp-Session-Id": f"mcp-sess-{i}"},
                json=_rpc(
                    "tools/call",
                    {"name": "get_pending_task", "arguments": {"task_id": m.task_id}},
                ),
            )
            sc = r_claim.json()["result"]["structuredContent"]
            assert sc["has_task"] is True
            assert hub.task_store.get_task(m.task_id).status == "running"

        steal = await c.post(
            "/mcp/worker-acct1/m4-wk",
            headers={"Mcp-Session-Id": "mcp-sess-intruder"},
            json=_rpc(
                "tools/call",
                {"name": "get_pending_task", "arguments": {"task_id": missions[0].task_id}},
            ),
        )
        assert steal.json()["result"]["structuredContent"]["has_task"] is False

        await asyncio.gather(
            *[
                c.post(
                    "/mcp/worker-acct1/m4-wk",
                    headers={"Mcp-Session-Id": f"mcp-sess-{i}"},
                    json=_rpc(
                        "tools/call",
                        {
                            "name": "apply_changeset",
                            "arguments": {
                                "operations": [
                                    {"op": "write", "path": f"f{i}.txt", "content": f"done-{i}\n"}
                                ]
                            },
                        },
                    ),
                )
                for i in range(5)
            ]
        )
        for i, m in enumerate(missions):
            ledger = hub.task_store.get_existing_ledger(m.task_id)
            assert ledger is not None
            paths = [fc.path for fc in ledger.changed_files()]
            assert paths == [f"f{i}.txt"]

        before_gen_calls = mock_cdp.is_generating_calls
        clock[0] += 10.0
        await sched.run_once()
        assert mock_cdp.is_generating_calls == before_gen_calls

        for m in missions:
            hub.task_store.complete_task(m.task_id, status="completed", summary="ok")
        reclaim_done = hub.task_store.claim_pending_task(
            worker_slot="acct1", task_id=missions[0].task_id, mcp_session_id="mcp-sess-new"
        )
        assert reclaim_done is None
        await sched.run_once()

        m_stuck = hub.task_store.create_mission(
            title="Unclaimed Connector",
            instructions="Test unclaimed handshake",
            backend_id="local",
            project_id="hs",
        )
        await sched.run_once()
        assert hub.task_store.get_task(m_stuck.task_id).status == "dispatched"
        trig_count_initial = len(mock_cdp.triggers)

        clock[0] += 70.0
        await sched.run_once()
        assert len(mock_cdp.triggers) == trig_count_initial + 1
        assert hub.task_store.get_task(m_stuck.task_id).status == "dispatched"

        wait_task = asyncio.create_task(
            hub.task_store.wait_for_tasks([m_stuck.task_id], timeout_s=600.0)
        )
        await asyncio.sleep(0.01)
        clock[0] += 70.0
        await sched.run_once()
        waited = await asyncio.wait_for(wait_task, timeout=1.0)
        assert waited["all_done"] is True
        failed_cap = hub.task_store.get_task(m_stuck.task_id)
        assert failed_cap is not None and failed_cap.status == "failed"
        rcpt = hub.task_store.get_receipt(m_stuck.task_id)
        summary_text = rcpt.summary if rcpt is not None else ""
        assert "get_pending_task unclaimed" in summary_text

        stdio = StdioHubBridge("http://127.0.0.1:18765", hub_key="m4-hub", transport=transport)
        w_out = await stdio.handle_tool_call(
            "wait_for_workers",
            {"task_ids": [m_stuck.task_id], "timeout_s": 600},
        )
        assert w_out["all_done"] is True
    await be.close()


async def test_module5_bounded_flight_recorder_tail_and_logs_api(tmp_path: Path) -> None:
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "日志" in html and "快照与回滚" not in html
    assert "data-log-cat" in html and "/api/logs" in js

    rec_dir = tmp_path / "flight_state"
    fr = FlightRecorder(rec_dir / "logs" / "flight.jsonl")
    pad = "x" * 900
    sample_tok = "sk-" + "supersecretvalue123456789"
    for i in range(360):
        fr.record(
            "tools/call",
            {
                "tool": "read_file",
                "idx": i,
                "pad": pad,
                "tok": sample_tok,
            },
        )
    fr.record(
        "task/dispatched",
        {"task_id": "T-99", "account_id": "acct1", "title": "派发任务"},
    )
    fr.record("tools/error", {"tool": "exec_command", "error": "Command timed out", "task_id": "T-99"})
    assert fr.log_path.stat().st_size > 250 * 1024

    raw_tail = fr.tail(limit=150)
    # 128 KB hard tail cap reads ~126 of the 362 ~1KB rows (proving bounded O(1) I/O!)
    assert 100 <= len(raw_tail) < 150
    assert "supersecretvalue12345" not in json.dumps(raw_tail)
    items_all = [format_flight_log_item(e) for e in raw_tail]
    assert items_all[0]["event"] == "tools/error"
    assert items_all[0]["is_error"] is True
    assert items_all[0]["badge"] == "失败"
    assert all(len(it["detail"]) <= 300 for it in items_all)
    assert any(it["badge"] == "派发" and "T-99" in it["summary"] for it in items_all)

    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="m5-k"), state_dir=rec_dir)
    app = build_full_app(
        hub,
        config_store=ConfigStore(rec_dir),
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as c:
        r_logs = await c.get("/api/logs?limit=50&category=task")
        assert r_logs.status_code == 200
        body = r_logs.json()
        assert body["category"] == "task" and len(body["logs"]) >= 1
        assert (await c.get("/api/snapshots")).status_code == 200
    await be.close()


async def test_module6_spawn_successor_shutting_down_and_tray_menu(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spawn_calls: list[dict[str, Any]] = []

    def _fake_popen(argv: list[str], **kwargs: Any) -> Any:
        cwd_val = Path(kwargs["cwd"]) if kwargs.get("cwd") else None
        spawn_calls.append({"argv": list(argv), "cwd": cwd_val, "env": dict(kwargs.get("env") or {})})
        return SimpleNamespace(pid=99999)

    monkeypatch.setattr(runtime.subprocess, "Popen", _fake_popen)
    monkeypatch.setenv("GEMBRIDGE_PORT", "19999")
    monkeypatch.setenv("_MEIPASS2", "C:\\Temp\\_MEI12345")

    ws_custom = tmp_path / "custom_ws"
    ws_custom.mkdir()
    expected_pid = str(os.getpid())

    monkeypatch.delattr(sys, "frozen", raising=False)
    ctrl_src_desk = runtime.ServerControl(
        state_dir=tmp_path / "st",
        host="127.0.0.1",
        workspace=ws_custom,
        tray=True,
        desktop=True,
    )
    ctrl_src_desk.spawn_successor()
    c1 = spawn_calls[-1]
    idx_wait = c1["argv"].index("--wait-for-exit")
    assert c1["argv"][idx_wait + 1] == expected_pid
    idx_ws = c1["argv"].index("--workspace")
    assert c1["argv"][idx_ws + 1] == str(ws_custom)
    assert c1["cwd"] == project_root()
    assert "GEMBRIDGE_PORT" not in c1["env"]
    assert "_MEIPASS2" not in c1["env"]

    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", r"D:\Dist\GemBridgeStudio.exe")
    ctrl_frz_desk = runtime.ServerControl(
        state_dir=tmp_path / "st",
        host="127.0.0.1",
        workspace=ws_custom,
        tray=True,
        desktop=True,
    )
    ctrl_frz_desk.spawn_successor()
    c2 = spawn_calls[-1]
    assert c2["argv"][0] == r"D:\Dist\GemBridgeStudio.exe"
    assert "-m" not in c2["argv"]
    assert c2["argv"][c2["argv"].index("--wait-for-exit") + 1] == expected_pid

    ctrl_frz_srv = runtime.ServerControl(
        state_dir=tmp_path / "st",
        host="127.0.0.1",
        workspace=ws_custom,
        tray=True,
        desktop=False,
    )
    ctrl_frz_srv.spawn_successor(open_browser=True)
    c3 = spawn_calls[-1]
    assert c3["argv"][:2] == [r"D:\Dist\GemBridgeStudio.exe", "serve"]
    assert c3["argv"][c3["argv"].index("--wait-for-exit") + 1] == expected_pid
    assert "--tray" in c3["argv"] and "--open-browser" in c3["argv"]
    monkeypatch.delattr(sys, "frozen", raising=False)

    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be}, auth=CapabilityAuth(hub_key="m6-k"), state_dir=tmp_path / "st"
    )
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "st"),
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
        enable_scheduler=False,
        antigravity_home=tmp_path / "ag",
    )
    ctrl_live = runtime.ServerControl(
        state_dir=tmp_path / "st", host="127.0.0.1", workspace=None, tray=False
    )
    ctrl_live.server = SimpleNamespace(should_exit=False)
    app.state.control = ctrl_live

    ws_messages: list[dict[str, Any]] = []
    accepted_ev = asyncio.Event()

    async def _ws_send(msg: dict[str, Any]) -> None:
        ws_messages.append(msg)
        if msg.get("type") == "websocket.accept":
            accepted_ev.set()

    async def _ws_recv() -> dict[str, Any]:
        if not accepted_ev.is_set():
            return {"type": "websocket.connect"}
        await asyncio.sleep(60)
        return {"type": "websocket.disconnect"}

    ws_scope = {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "scheme": "ws",
        "path": "/ws/events",
        "raw_path": b"/ws/events",
        "query_string": b"",
        "root_path": "",
        "subprotocols": [],
        "headers": [(b"host", b"127.0.0.1:18765")],
        "client": ("127.0.0.1", 55555),
    }
    ws_task = asyncio.create_task(app(ws_scope, _ws_recv, _ws_send))
    await asyncio.wait_for(accepted_ev.wait(), timeout=1.0)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18765"
    ) as c:
        assert (await c.get("/health")).status_code == 200
        sd_resp = await c.post("/api/system/shutdown")
        assert sd_resp.status_code == 200
        h_dying = await c.get("/health")
        assert h_dying.status_code == 503
        assert h_dying.json()["status"] == "shutting_down"

    await asyncio.wait_for(ws_task, timeout=1.0)
    assert any(m.get("type") == "websocket.close" for m in ws_messages)

    bg_visible = [False]
    restarted: list[bool] = []
    quit_called: list[bool] = []
    menu_updates: list[bool] = []

    def _toggle_vis() -> None:
        bg_visible[0] = not bg_visible[0]

    actions = TrayActions(
        console_url="http://127.0.0.1:18765",
        toggle_visibility=_toggle_vis,
        is_background_visible=lambda: bg_visible[0],
        restart=lambda: restarted.append(True),
        graceful_quit=lambda: quit_called.append(True),
    )
    tray = GemBridgeTray(actions)
    menu = tray.build_menu()
    items = list(menu.items)
    labels_hidden = [
        str(it.text)
        for it in items
        if getattr(it, "text", None) and not str(it.text).startswith("-")
    ]
    assert "打开控制台" in labels_hidden
    assert "后台窗口可见" in labels_hidden
    assert "重启 GemBridge" in labels_hidden
    assert "安全退出" in labels_hidden
    assert all("令牌" not in lbl for lbl in labels_hidden)

    vis_item = next(it for it in items if "后台窗口" in str(it.text))
    fake_icon = SimpleNamespace(update_menu=lambda: menu_updates.append(True))
    vis_item(fake_icon)
    assert bg_visible[0] is True
    assert menu_updates == [True]
    assert str(vis_item.text) == "后台窗口不可见"

    vis_item(fake_icon)
    assert bg_visible[0] is False
    assert len(menu_updates) == 2
    assert str(vis_item.text) == "后台窗口可见"

    await be.close()
