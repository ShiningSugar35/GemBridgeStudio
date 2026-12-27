"""Tests for M3: browser resolver, DesktopIsolator, auto-allow, CDP client, and worker pool."""

from __future__ import annotations

import ctypes
from pathlib import Path
from typing import Any

import pytest

from gembridge.browser import (
    ISOLATION_LABELS,
    AccountCapabilities,
    BrowserEnvironmentResolver,
    CDPClient,
    DesktopIsolator,
    DiscoveredModel,
    IsolatedProcess,
    MultiAccountWorkerPool,
    RalphLoopSupervisor,
    build_auto_allow_js,
    build_linux_xvfb_commands,
    build_startupinfo_classes,
    classify_and_select_model,
    evaluate_auto_allow_candidate,
    install_auto_allow_via_cdp,
    match_custom_model_label,
    pointer_width_bits,
)
from gembridge.core import AccountSlotConfig, TaskCapsule
from gembridge.gateway import TaskRuntimeStore


def _make_mock_cdp(
    *,
    models_payload: dict[str, Any] | None = None,
    generating: bool = False,
    needs_auth: bool = False,
) -> tuple[CDPClient, list[tuple[str, dict[str, Any] | None]]]:
    calls: list[tuple[str, dict[str, Any] | None]] = []
    tab_counter = 0
    live_targets: dict[str, dict[str, Any]] = {}

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        nonlocal tab_counter
        calls.append((method, params))
        if method == "Browser.getVersion":
            return {"product": "Chrome/137.0.0.0"}
        if method == "Target.createTarget":
            tab_counter += 1
            tid = f"tab-{tab_counter}"
            url = str((params or {}).get("url") or "https://gemini.google.com/app")
            live_targets[tid] = {"targetId": tid, "type": "page", "url": url}
            return {"targetId": tid}
        if method == "Target.getTargets":
            return {"targetInfos": list(live_targets.values())}
        if method == "Target.closeTarget":
            live_targets.pop(str((params or {}).get("targetId") or ""), None)
            return {}
        if method == "Runtime.evaluate":
            expr = str((params or {}).get("expression") or "")
            if "#profile_path" in expr:
                return {
                    "result": {
                        "value": {
                            "profile_path": "/data/profiles/acct1",
                            "account_email": "alice@example.com",
                            "account_label": "Google Account: alice@example.com",
                        }
                    }
                }
            if "data-model-option" in expr and "models" in expr:
                return {"result": {"value": models_payload or {"models": []}}}
            if "data-generating" in expr:
                return {"result": {"value": generating}}
            if "accounts.google.com" in expr:
                return {"result": {"value": needs_auth}}
            if "gembridgeAutoAllowInstalled" in expr:
                return {"result": {"value": "installed"}}
            return {"result": {"value": True}}
        return {}

    return CDPClient("ws://127.0.0.1:9320/devtools/browser", command_handler=handler), calls


async def test_browser_resolver_discovery_and_cdp_probe(tmp_path: Path) -> None:
    fake_files = {
        Path("D:/软件/Microsoft/Edge/Application/msedge.exe"),
        Path("D:/软件/Google/Chrome/Application/chrome.exe"),
        Path("/snap/bin/chromium"),
    }

    def norm_set(s: set[Path]) -> set[str]:
        return {str(p).lower().replace("\\", "/") for p in s}

    norm_files = norm_set(fake_files)
    resolver = BrowserEnvironmentResolver(
        is_file=lambda p: str(p).lower().replace("\\", "/") in norm_files,
        which=lambda name: None,
        env={"GEMBRIDGE_DATA_DIR": str(tmp_path / "data")},
    )
    win_browsers = resolver.discover_browsers(
        platform_override="win32",
        extra_roots=[Path("D:/软件")],
    )
    assert [b.kind for b in win_browsers] == ["chrome", "edge"]

    linux_browsers = resolver.discover_browsers(platform_override="linux")
    assert [b.kind for b in linux_browsers] == ["chromium"]
    assert linux_browsers[0].source == "snap"

    storage = resolver.select_storage_root(candidates=[tmp_path / "custom_data"])
    assert storage.is_dir()
    prof = resolver.profile_dir_for_account("work acct #1", storage_root=storage)
    assert prof.is_dir()

    flags = resolver.build_launch_flags(prof, 9333, background_anti_occlusion=True)
    assert "--remote-debugging-port=9333" in flags
    assert "--disable-features=CalculateNativeWinOcclusion" in flags

    cdp, _ = _make_mock_cdp()
    verified = await resolver.probe_active_profile_via_cdp(cdp)
    assert verified.profile_path == "/data/profiles/acct1"
    assert verified.account_email == "alice@example.com"
    assert verified.browser_version == "Chrome/137.0.0.0"


async def test_desktop_isolator_win_linux_and_visibility_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    taskkill_calls: list[list[str]] = []

    def _fake_subprocess_run(argv: list[str], **kw: Any) -> SimpleNamespace:
        taskkill_calls.append(list(argv))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("gembridge.browser.isolator.subprocess.run", _fake_subprocess_run)
    # Pointer-width safety checks
    bits = pointer_width_bits()
    assert bits in (32, 64)
    si_cls, pi_cls = build_startupinfo_classes()
    si = si_cls()
    pi = pi_cls()
    assert ctypes.sizeof(si) >= ctypes.sizeof(ctypes.c_void_p) * 5
    assert ctypes.sizeof(pi) >= ctypes.sizeof(ctypes.c_void_p) * 2

    # Windows hidden desktop -> success
    class _DummyProc:
        def __init__(self, pid: int = 100) -> None:
            self.pid = pid
            self.terminated = False

        def terminate(self) -> None:
            self.terminated = True

    win_iso = DesktopIsolator(
        platform_override="win32",
        win_hidden_launcher=lambda argv, desk, env: IsolatedProcess(
            pid=777,
            mode="win_hidden_desktop",
            label=ISOLATION_LABELS["win_hidden_desktop"],
            desktop_name=desk,
        ),
        popen_factory=lambda *a, **kw: _DummyProc(888),
    )
    hidden = win_iso.launch(["chrome.exe"], visible=False, desktop_name="GBDesk")
    assert hidden.mode == "win_hidden_desktop" and hidden.desktop_name == "GBDesk"
    assert hidden.label == "Windows 原生后台隔离桌面"

    # Graceful fallback to minimized when CreateDesktopW raises OSError
    def _fail_desk(*args: Any) -> IsolatedProcess:
        raise OSError("access denied")

    win_fallback = DesktopIsolator(
        platform_override="win32",
        win_hidden_launcher=_fail_desk,
        popen_factory=lambda *a, **kw: _DummyProc(889),
    )
    fb_proc = win_fallback.launch(["chrome.exe"], visible=False)
    assert fb_proc.mode == "win_minimized"

    # Linux Xvfb command builder + launch
    xvfb_cmd, wm_cmd = build_linux_xvfb_commands(
        42,
        which=lambda name: "/usr/bin/openbox" if name == "openbox" else None,
    )
    assert xvfb_cmd[:2] == ["Xvfb", ":42"]
    assert wm_cmd == ["/usr/bin/openbox"]

    spawned: list[list[str]] = []

    def _fake_popen(argv: list[str], **kw: Any) -> _DummyProc:
        spawned.append(argv)
        return _DummyProc(len(spawned) + 10)

    linux_iso = DesktopIsolator(
        platform_override="linux",
        which=lambda name: "/usr/bin/Xvfb" if name == "Xvfb" else ("/usr/bin/openbox" if name == "openbox" else None),
        popen_factory=_fake_popen,
    )
    lx = linux_iso.launch(["google-chrome"], visible=False, display_num=42)
    assert lx.mode == "linux_xvfb" and lx.display == ":42"
    assert any("Xvfb" in cmd[0] for cmd in spawned)

    # 1-click visibility switch flushes cookies via graceful_close before relaunch
    flushed = []

    async def _flush() -> None:
        flushed.append(True)

    vis = await win_iso.switch_visibility(hidden, ["chrome.exe"], to_visible=True, graceful_close=_flush)
    assert flushed == [True]
    assert vis.mode == "visible"
    assert ["taskkill", "/T", "/F", "/PID", "777"] in taskkill_calls
    assert win_iso.supports_background_isolation() is True


async def test_shadow_dom_auto_allow_scoping() -> None:
    ok, tier = evaluate_auto_allow_candidate(
        "Always allow",
        "Allow GemBridge to call read_file on your workspace?",
        ["GemBridge"],
    )
    assert ok is True and tier == "primary"

    ok_zh, tier_zh = evaluate_auto_allow_candidate(
        "允许一次",
        "是否允许 GemBridge 执行命令？",
        ["GemBridge"],
    )
    assert ok_zh is True and tier_zh == "fallback"

    # Unrelated MCP app or button outside whitelist must NOT click
    ok_other, reason = evaluate_auto_allow_candidate(
        "Always allow",
        "Allow RandomOtherApp to delete files?",
        ["GemBridge"],
    )
    assert ok_other is False and reason == "app_not_in_context"

    # Context beyond 1500 char guard cannot match trailing app name
    far_ctx = ("x" * 1600) + " GemBridge"
    ok_far, _ = evaluate_auto_allow_candidate("Always allow", far_ctx, ["GemBridge"], max_context_chars=1500)
    assert ok_far is False

    js = build_auto_allow_js(["GemBridge"], poll_interval_ms=600, max_context_chars=1500)
    assert "shadowRoot" in js
    assert "WeakSet" in js
    assert "MutationObserver" in js
    assert "600" in js

    cdp, calls = _make_mock_cdp()
    res = await install_auto_allow_via_cdp(cdp, ["GemBridge"])
    assert res == "installed"
    methods = [m for m, _ in calls]
    assert "Target.setAutoAttach" in methods
    assert "Page.addScriptToEvaluateOnNewDocument" in methods


def test_dynamic_auto_vs_custom_model_selection() -> None:
    caps = AccountCapabilities(
        models=[
            DiscoveredModel(label="Gemini Flash"),
            DiscoveredModel(label="Gemini Pro"),
            DiscoveredModel(label="4 Carbon"),
        ]
    )
    assert match_custom_model_label("geminipro", [m.label for m in caps.models]) == "Gemini Pro"
    assert match_custom_model_label("4carbon", [m.label for m in caps.models]) == "4 Carbon"
    assert match_custom_model_label("Carbon", [m.label for m in caps.models]) == "4 Carbon"

    deep_sel = classify_and_select_model(caps, mode="auto", task_weight="deep")
    assert deep_sel.model_label == "Gemini Pro"

    fast_sel = classify_and_select_model(caps, mode="auto", task_weight="fast")
    assert fast_sel.model_label == "Gemini Flash"

    # Custom explicit pin
    custom_sel = classify_and_select_model(
        caps,
        mode="custom",
        custom_model_label="GeminiPro",
    )
    assert custom_sel.model_label == "Gemini Pro"

    # Custom without explicit model fails cleanly
    with pytest.raises(ValueError, match="requires an explicit"):
        classify_and_select_model(caps, mode="custom")


async def test_multi_account_pool_tab_mux_hibernation_and_ralph_loop(tmp_path: Path) -> None:
    clients: dict[str, tuple[CDPClient, list[tuple[str, dict[str, Any] | None]]]] = {}

    async def cdp_factory(slot) -> CDPClient:
        cli, calls = _make_mock_cdp(
            models_payload={
                "models": [
                    {"label": "Gemini Pro", "thinking_tiers": ["Low", "High", "XHigh"]},
                ]
            }
        )
        clients[slot.config.account_id] = (cli, calls)
        return cli

    pool = MultiAccountWorkerPool(
        cdp_factory=cdp_factory,
        idle_hibernate_s=60.0,
        base_cdp_port=9400,
        storage_root=tmp_path / "browser_storage",
    )
    pool.register_account(AccountSlotConfig(account_id="acct_a", profile_dir=str(tmp_path / "pa")))
    pool.register_account(AccountSlotConfig(account_id="acct_b", profile_dir=str(tmp_path / "pb")))
    assert pool.slots["acct_a"].cdp_port != pool.slots["acct_b"].cdp_port

    # Tab multiplexing: same account, 2 projects -> 2 tabs in same browser process
    t1 = await pool.ensure_project_tab("acct_a", "proj1")
    t1_again = await pool.ensure_project_tab("acct_a", "proj1")
    t2 = await pool.ensure_project_tab("acct_a", "proj2")
    assert t1.target_id == t1_again.target_id
    assert t2.target_id != t1.target_id

    # Multi-account parallel fanout on same project
    tasks = [
        TaskCapsule(task_id="T1", project_id="proj1", instructions="part 1"),
        TaskCapsule(task_id="T2", project_id="proj1", instructions="part 2"),
    ]
    assignments = pool.plan_parallel_fanout("proj1", tasks, use_git_worktrees=True)
    assert {a.account_id for a in assignments} == {"acct_a", "acct_b"}
    assert all(a.worktree_branch is not None for a in assignments)

    # Dispatch selects model + highest tier + injects short trigger
    res = await pool.dispatch_task("acct_a", tasks[0])
    assert res["status"] == "dispatched"
    assert res["model"] is None
    assert res["execution_mode"] == "chat"
    assert len(res["trigger"]) <= 80

    # Idle hibernation flushes via Browser.close
    hibernated = await pool.hibernate_idle(now=pool.slots["acct_a"].last_active_at + 120.0)
    assert "acct_a" in hibernated
    assert pool.slots["acct_a"].hibernated is True
    assert any(m == "Browser.close" for m, _ in clients["acct_a"][1])

    # Ralph-Loop autonomous supervisor transitions
    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    mission = store.create_mission(instructions="Ship feature", backend_id="local", max_turns=2)
    sup = RalphLoopSupervisor(store, stuck_timeout_s=30.0)

    # 1) Stopped without report_task_done -> auto-continue
    idle_cdp, _ = _make_mock_cdp(generating=False, needs_auth=False)
    m1 = await sup.step_mission(mission.mission_id, idle_cdp)
    assert m1.turn == 1 and m1.status == "running"
    assert m1.checkpoints[-1]["action"] == "auto_continue_sent"

    # 2) Stuck generating beyond timeout -> Page.reload
    stuck_cdp, stuck_calls = _make_mock_cdp(generating=True, needs_auth=False)
    m2 = await sup.step_mission(mission.mission_id, stuck_cdp, generating_elapsed_s=45.0)
    assert any(m == "Page.reload" for m, _ in stuck_calls)
    assert m2.checkpoints[-1]["action"] == "reloaded_stuck_tab"

    # 3) Needs human auth -> pause cleanly
    auth_cdp, _ = _make_mock_cdp(needs_auth=True)
    m3 = await sup.step_mission(mission.mission_id, auth_cdp)
    assert m3.status == "needs_human"

    # 4) Receipt completed transitions mission cleanly
    store.complete_task(mission.task_id, status="completed", summary="done")
    mission2 = store.get_mission(mission.mission_id)
    assert mission2 is not None and mission2.status == "completed"


async def test_cdp_dom_selector_regressions_for_gemini_ui() -> None:
    captured: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Runtime.evaluate":
            captured.append(str((params or {}).get("expression") or ""))
            return {"result": {"value": {"models": [{"label": "Carbon"}]}}}
        return {}

    cdp = CDPClient("ws://127.0.0.1:9320/devtools/browser", command_handler=handler)
    await cdp.discover_account_models()
    discover_js = captured[-1]
    assert "bard-mode-option-" in discover_js
    assert "uploader" in discover_js
    assert "aria-expanded" in discover_js
    assert "split(/\\r?\\n/)" in discover_js
    assert "IGNORE_BADGE_RE" in discover_js

    await cdp.select_model("Carbon")
    select_js = captured[-1]
    assert "bard-mode-option-" in select_js
    assert "uploader" in select_js
    assert "aria-expanded" in select_js

    await cdp.is_generating()
    gen_js = captured[-1]
    assert "loading-content-spinner" in gen_js
    assert "bard-sidenav" in gen_js
    assert "side-navigation-v2" not in gen_js
    assert "mat-progress-spinner" in gen_js

    mention_js = CDPClient._composer_mention_and_send_js("GemBridge", " go", "@GemBridge go")
    insert_js = CDPClient._composer_insert_and_send_js("hello")
    for js in (mention_js, insert_js):
        assert 'button[aria-label="发送"]' in js
        assert "button[aria-label*=\"发送\"]" not in js
        assert "更多选项" in js
        assert "mat-mdc-menu-trigger" in js
        assert "bard-sidenav" in js
        assert "side-navigation-v2" not in js
    assert "at-mentions-v2-item" in mention_js
