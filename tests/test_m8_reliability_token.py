"""Regression tests for idempotent envs, Ralph-Loop pacing, tool payload & token budgets."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from gembridge.backends import LocalBackend, apply_patch_text
from gembridge.browser import MultiAccountWorkerPool, RalphLoopSupervisor
from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.pool import TabSession
from gembridge.core import WorkspaceRoot
from gembridge.core.ledger import OutputCompactor
from gembridge.desktop import DesktopJSBridge
from gembridge.gateway import CapabilityAuth, GemBridgeHub, create_app
from gembridge.gateway.catalog import list_tools_for_scope
from gembridge.gateway.tools import TaskRuntimeStore, ToolDispatcher
from gembridge.integrations import StdioHubBridge
from gembridge.ui import ConfigStore, build_full_app


def _rpc(method: str, params: dict | None = None, req_id: int = 1) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


def _payload(resp: Any) -> dict[str, Any]:
    res = resp.json()["result"]
    if isinstance(res.get("structuredContent"), dict):
        return res["structuredContent"]
    return json.loads(res["content"][0]["text"])


def test_desktop_bridge_open_external_https_only(monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[str] = []
    import webbrowser

    monkeypatch.setattr(webbrowser, "open", lambda url: opened.append(url) or True)
    bridge = DesktopJSBridge()
    assert bridge.open_external("javascript:alert(1)") is False
    assert bridge.open_external("http://example.com") is False
    assert bridge.open_external("") is False
    assert opened == []
    assert bridge.open_external("https://example.com/docs") is True
    assert opened == ["https://example.com/docs"]


async def test_post_environments_idempotent_reuse(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "state")
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "state"),
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        payload = {"kind": "local", "label": "整台电脑", "full_access": True, "roots": []}
        r1 = await c.post("/api/environments", json=payload)
        r2 = await c.post("/api/environments", json=payload)
        r3 = await c.post("/api/environments", json=payload)
        assert r1.status_code == 200 and r2.status_code == 200 and r3.status_code == 200
        bid = r1.json()["backend_id"]
        assert r2.json()["backend_id"] == bid and r2.json().get("reused") is True
        assert r3.json()["backend_id"] == bid and r3.json().get("reused") is True

        listed = (await c.get("/api/environments")).json()["registered"]
        full_items = [
            r for r in listed if r["full_access"] is True and r["category"] == "local"
        ]
        assert len(full_items) == 1 and full_items[0]["backend_id"] == bid

        dir_a = await c.post(
            "/api/environments",
            json={"kind": "local", "roots": [{"root_id": "main", "path": str(ws)}]},
        )
        dir_b = await c.post(
            "/api/environments",
            json={
                "kind": "local",
                "label": "duplicate-alias",
                "roots": [{"root_id": "other", "path": str(ws) + "\\"}],
            },
        )
        assert dir_a.json()["backend_id"] == dir_b.json()["backend_id"]
        assert dir_b.json().get("reused") is True
        listed2 = (await c.get("/api/environments")).json()["registered"]
        dir_items = [
            r
            for r in listed2
            if r["category"] == "local" and not r["full_access"] and not r["is_default"]
        ]
        assert len(dir_items) == 1

        rm = await c.delete(f"/api/environments/{bid}")
        assert rm.status_code == 200 and rm.json()["removed"] == bid
        r_after = await c.post("/api/environments", json=payload)
        assert r_after.json()["backend_id"] != bid or r_after.json().get("reused") is not True
    await be.close()


async def test_ralph_loop_grace_cooldown_and_real_continue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    rec = store.create_mission(
        instructions="修复解析器并跑通单测", backend_id="local", max_turns=10
    )
    prompts: list[str] = []

    class _FakeCDP:
        async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
            return False

        async def is_generating(self, *, session_id: str | None = None) -> bool:
            return False

        async def send_continue_prompt(
            self, text: str, *, session_id: str | None = None
        ) -> bool:
            prompts.append(text)
            return True

        async def inject_task_trigger(self, *args: Any, **kwargs: Any) -> str:
            raise AssertionError("inject_task_trigger must NOT be used for auto-continue")

    clock = [1000.0]
    monkeypatch.setattr("gembridge.browser.pool.time.monotonic", lambda: clock[0])
    sup = RalphLoopSupervisor(
        store, min_continue_cooldown_s=35.0, dispatch_grace_s=45.0
    )
    sup.note_dispatched(rec.task_id, at=1000.0)
    cdp = _FakeCDP()

    # Inside 45s dispatch grace: never burn turns or send auto_continue_sent
    for t in (1002.0, 1015.0, 1044.9):
        clock[0] = t
        out = await sup.step_mission(rec.mission_id, cdp, session_id="s1")  # type: ignore[arg-type]
        assert out.turn == 0
        assert all(cp.get("action") != "auto_continue_sent" for cp in out.checkpoints)
        assert prompts == []

    # Past grace -> sends real continue text with task_id and completion gate
    clock[0] = 1046.0
    out1 = await sup.step_mission(rec.mission_id, cdp, session_id="s1")  # type: ignore[arg-type]
    assert out1.turn == 1 and out1.status == "running"
    assert out1.checkpoints[-1]["action"] == "auto_continue_sent"
    assert len(prompts) == 1
    assert f"继续执行任务 #{rec.task_id}" in prompts[0]
    assert f"report_task_done(task_id='{rec.task_id}', status='completed')" in prompts[0]
    assert "get_pending_task" not in prompts[0]

    # Cooldown (<35s since last continue) -> no extra turns/prompts
    clock[0] = 1060.0
    out2 = await sup.step_mission(rec.mission_id, cdp, session_id="s1")  # type: ignore[arg-type]
    assert out2.turn == 1 and len(prompts) == 1
    assert out2.checkpoints[-1]["action"] == "auto_continue_sent"

    # Recent tool activity (<45s) suppresses nudges even after continue cooldown elapsed
    clock[0] = 1080.0
    out3 = await sup.step_mission(  # type: ignore[arg-type]
        rec.mission_id, cdp, session_id="s1", last_tool_call_at=1070.0
    )
    assert out3.turn == 1 and len(prompts) == 1

    # Cooldown and tool inactivity both satisfied -> next turn proceeds
    clock[0] = 1125.0
    out4 = await sup.step_mission(  # type: ignore[arg-type]
        rec.mission_id, cdp, session_id="s1", last_tool_call_at=1070.0
    )
    assert out4.turn == 2
    assert out4.checkpoints[-1]["action"] == "fresh_tab_handoff"


async def test_cdp_client_js_fixes_and_send_continue(monkeypatch: pytest.MonkeyPatch) -> None:
    bg_calls: list[tuple[str, dict[str, Any]]] = []

    async def _usage_cmd(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        bg_calls.append((method, dict(params or {})))
        if method == "Target.createTarget":
            return {"targetId": "t_usage_bg"}
        if method == "Target.attachToTarget":
            return {"sessionId": "sid_usage_bg"}
        if method == "Runtime.evaluate":
            return {"result": {"value": {"gql": ['{"data":{"viewer":{"if_can_see_usage_limits":{"rpcs":{"getUsageInfo":{"currentUsagePercent":12,"weeklyUsagePercent":28}}}}}}'], "text": "", "bars": []}}}
        return {}

    cdp_u = CDPClient("ws://127.0.0.1:1/ws", command_handler=_usage_cmd)
    u_res = await cdp_u.fetch_usage_limits()
    assert u_res["ok"] is True and u_res["channel"] == "graphql"
    assert any(m == "Target.createTarget" and p.get("background") is True for m, p in bg_calls)
    assert any(m == "Page.navigate" and "/usage" in str(p.get("url")) for m, p in bg_calls)
    assert any(m == "Target.closeTarget" and p.get("targetId") == "t_usage_bg" for m, p in bg_calls)

    captured: list[str] = []

    async def fake_eval(
        self: CDPClient, expression: str, *, session_id: str | None = None
    ) -> Any:
        captured.append(expression)
        return True

    monkeypatch.setattr(CDPClient, "evaluate_js", fake_eval)
    cdp = CDPClient("ws://127.0.0.1:1/ws")

    from gembridge.core.models import TaskCapsule

    trig = await cdp.inject_task_trigger(
        TaskCapsule(task_id="T1", instructions="x", backend_id="local")
    )
    assert len(trig) <= 80
    js_insert = captured[-1]
    assert "document.execCommand('selectAll')" in js_insert
    assert "document.execCommand('insertText', false, text)" in js_insert
    assert "await sleep(120)" in js_insert

    assert await cdp.send_prompt_text("hello") is True
    assert "document.execCommand('insertText'" in captured[-1]

    assert await cdp.send_continue_prompt("继续执行任务") is True
    assert json.dumps("继续执行任务", ensure_ascii=True) in captured[-1]

    await cdp.is_generating()
    gen_js = captured[-1]
    assert "mat-progress-spinner" in gen_js and "aria-busy" in gen_js
    assert "data-generating" in gen_js and 'data-test-id*="stop"' in gen_js


async def test_pool_dead_cdp_self_heals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from gembridge.core.models import AccountSlotConfig

    created: list[CDPClient] = []

    async def _factory(slot: Any) -> CDPClient:
        async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
            if method == "Browser.getVersion":
                return {"product": "Chrome/137"}
            if method == "Target.getTargets":
                return {
                    "targetInfos": [
                        {"targetId": "t1", "type": "page", "url": "https://gemini.google.com/app"}
                    ]
                }
            if method == "Target.attachToTarget":
                return {"sessionId": "sid-t1"}
            if method == "Runtime.evaluate":
                return {"result": {"value": "installed"}}
            return {}

        c = CDPClient("ws://127.0.0.1:9999/browser", command_handler=handler)
        created.append(c)
        return c

    pool = MultiAccountWorkerPool(cdp_factory=_factory, storage_root=tmp_path / "browser_storage")
    pool.register_account(
        AccountSlotConfig(account_id="dead1", profile_dir=str(tmp_path / "p"))
    )
    slot = await pool.ensure_started("dead1")
    assert len(created) == 1 and slot.cdp_client is created[0]

    # 1) Dead WebSocket flag triggers cold reconnect and clears stale tab sessions
    stale_ws = SimpleNamespace(closed=True, close=None)

    async def _close_ws() -> None:
        return None

    stale_ws.close = _close_ws
    slot.cdp_client._ws = stale_ws
    slot.tabs["p1"] = TabSession(
        account_id="dead1", project_id="p1", target_id="gone", session_id="old-sid"
    )
    slot2 = await pool.ensure_started("dead1")
    assert len(created) == 2 and slot2.cdp_client is created[1]
    assert slot2.tabs == {} and slot2.hibernated is False

    # 2) Alive connection is reused without spawning new client
    slot3 = await pool.ensure_started("dead1")
    assert slot3.cdp_client is created[1] and len(created) == 2

    # 3) Browser.getVersion failure triggers reconnect too
    async def _boom(method: str, params: dict[str, Any] | None = None, **kw: Any) -> dict[str, Any]:
        raise RuntimeError("CDP target crashed")

    monkeypatch.setattr(created[1], "send", _boom)
    slot4 = await pool.ensure_started("dead1")
    assert len(created) == 3 and slot4.cdp_client is created[2]


def test_output_compactor_tail_bias_keeps_stack_trace() -> None:
    head = "H" * 8000
    tail_trace = "Traceback (most recent call last):\n  File \"app.py\", line 1\nValueError: ROOT_CAUSE_TAIL\n"
    text = head + ("x" * 8000) + tail_trace
    comp = OutputCompactor(max_bytes=2048)
    default_out = comp.compact(text)
    tail_out = comp.compact(text, tail_bias=True)
    assert default_out.truncated and tail_out.truncated
    assert len(tail_out.text.encode("utf-8")) <= 2048
    assert "ValueError: ROOT_CAUSE_TAIL" in tail_out.text
    assert "ValueError: ROOT_CAUSE_TAIL" in default_out.text
    # Tail-biased keeps ~35% head vs ~65% head by default
    head_part_tail = tail_out.text.split("\n... [truncated", 1)[0]
    head_part_def = default_out.text.split("\n... [truncated", 1)[0]
    assert len(head_part_tail) < len(head_part_def)


async def test_exec_command_nonzero_exit_tail_biased(tmp_path: Path) -> None:
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(tmp_path), is_primary=True)])
    cmd = (
        f'"{sys.executable}" -c "import sys; '
        "sys.stderr.write('E' * 9000 + chr(10) + 'TAIL_ERROR_MARKER' + chr(10)); sys.exit(3)\""
    )
    res = await be.exec_command(cmd, timeout_s=30.0)
    assert res.exit_code == 3
    assert res.truncated is True
    assert "TAIL_ERROR_MARKER" in res.stderr
    await be.close()


async def test_dispatcher_auto_task_association_and_last_tool_call(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    disp = ToolDispatcher({"local": be}, task_store=store)

    m1 = store.create_mission(instructions="first", backend_id="local")
    t1 = m1.task_id
    store.claim_pending_task(task_id=t1, worker_slot="acct-1", claim=True)

    # Anonymous exec_command (no task_id, no worker_slot) with exactly 1 running task
    before_count = len(store.get_or_create_ledger(t1).build_receipt(status="running").commands)
    out = await disp.call_tool("exec_command", {"command": "echo auto-ledger", "shell": "auto"})
    assert out["exit_code"] == 0
    after_cmds = store.get_or_create_ledger(t1).build_receipt(status="running").commands
    assert len(after_cmds) == before_count + 1
    assert disp.last_tool_call_at(t1) is not None

    # Anonymous apply_changeset binds to the sole running task ledger
    cs = await disp.call_tool(
        "apply_changeset",
        {"operations": [{"op": "write", "path": "a.txt", "content": "hello\n"}]},
    )
    assert cs["task_id"] == t1
    changed_paths = [f.path for f in store.get_or_create_ledger(t1).changed_files()]
    assert "a.txt" in changed_paths
    assert (ws / "a.txt").is_file()

    # Two running tasks: anonymous call does NOT misattribute, worker_slot match does
    m2 = store.create_mission(instructions="second", backend_id="local")
    t2 = m2.task_id
    store.claim_pending_task(task_id=t2, worker_slot="acct-2", claim=True)
    cmd_count_t1 = len(store.get_or_create_ledger(t1).build_receipt(status="running").commands)
    cmd_count_t2 = len(store.get_or_create_ledger(t2).build_receipt(status="running").commands)

    await disp.call_tool("exec_command", {"command": "echo ambiguous"}, worker_slot=None)
    assert len(store.get_or_create_ledger(t1).build_receipt(status="running").commands) == cmd_count_t1
    assert len(store.get_or_create_ledger(t2).build_receipt(status="running").commands) == cmd_count_t2

    await disp.call_tool("exec_command", {"command": "echo slot-two"}, worker_slot="acct-2")
    assert len(store.get_or_create_ledger(t2).build_receipt(status="running").commands) == cmd_count_t2 + 1
    assert len(store.get_or_create_ledger(t1).build_receipt(status="running").commands) == cmd_count_t1
    await be.close()


async def test_public_alias_tools_compact_json_and_prehydration(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "mod.py").write_text(
        "def alpha(x):\n    return x + 1\n\ndef beta(y):\n    return y * 2\n",
        encoding="utf-8",
    )
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be},
        auth=CapabilityAuth(hub_key="hub-k", worker_keys={"acct1": "wk-1"}),
        state_dir=tmp_path / "st",
    )
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)

    assert len(list_tools_for_scope("hub")) == 22
    pub_defs = list_tools_for_scope("hub", is_public_alias=True)
    assert len(pub_defs) == 18
    assert "dispatch_autonomous_mission" not in {t["name"] for t in pub_defs}
    read_files_spec = next(s for s in pub_defs if s["name"] == "read_files")
    item_props = read_files_spec["inputSchema"]["properties"]["files"]["items"]["properties"]
    assert item_props["mode"]["enum"] == ["text", "outline"]
    assert "max_symbols" in item_props

    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        pub_list = await c.post("/mcp?token=hub-k", json=_rpc("tools/list"))
        pub_names = {t["name"] for t in pub_list.json()["result"]["tools"]}
        assert len(pub_names) == 18 and "dispatch_autonomous_mission" not in pub_names

        hub_list = await c.post("/mcp/hub/hub-k", json=_rpc("tools/list"))
        assert len(hub_list.json()["result"]["tools"]) == 22

        compact_r = await c.post(
            "/mcp/hub/hub-k",
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"path": "mod.py"}}),
        )
        text_block = compact_r.json()["result"]["content"][0]["text"]
        parsed = json.loads(text_block)
        assert text_block == json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))

        outlines = await c.post(
            "/mcp/hub/hub-k",
            json=_rpc(
                "tools/call",
                {
                    "name": "read_files",
                    "arguments": {
                        "files": [
                            {"path": "mod.py", "mode": "outline", "max_symbols": 10},
                            {"path": "mod.py", "start_line": 1, "end_line": 1},
                        ]
                    },
                },
            ),
        )
        multi = _payload(outlines)
        assert multi["count"] == 2
        names = {s["name"] for s in multi["files"][0]["symbols"]}
        assert {"alpha", "beta"} <= names
        assert multi["files"][1]["content"].startswith("1|")

        dm = _payload(
            await c.post(
                "/mcp/hub/hub-k",
                json=_rpc(
                    "tools/call",
                    {
                        "name": "dispatch_autonomous_mission",
                        "arguments": {
                            "instructions": "更新 mod.py 并验证",
                            "context_files": ["mod.py"],
                            "backend_id": "local",
                        },
                    },
                ),
            )
        )
        claim_resp = await c.post(
            "/mcp/worker-acct1/wk-1",
            json=_rpc("tools/call", {"name": "get_pending_task", "arguments": {}}),
        )
        raw_text = claim_resp.json()["result"]["content"][0]["text"]
        assert len(raw_text.encode("utf-8")) <= 6144
        claimed = json.loads(raw_text)
        assert claimed["has_task"] is True and claimed["task"]["task_id"] == dm["task_id"]
        task_data = claimed["task"]
        assert task_data["workspace_roots"]
        assert task_data["workspace_roots"][0]["root_id"] == "main"
        assert task_data["completion_gate"] == "运行验证命令确认 exit_code=0 后再调用 report_task_done"
        assert "progress_so_far" in task_data
        outlined_paths = {o["path"] for o in task_data["context_outlines"]}
        assert "mod.py" in outlined_paths
    await be.close()


def test_patch_mismatch_reports_line_count_and_hint() -> None:
    src = "a = 1\nb = 2\nc = 3\n"
    bad_search = "<<<<<<< SEARCH\nnot_present = 99\n=======\nnot_present = 100\n>>>>>>> REPLACE\n"
    with pytest.raises(ValueError) as exc_info:
        apply_patch_text(src, bad_search)
    msg = str(exc_info.value)
    assert "total_lines=3" in msg
    assert "Call read_file(start_line=..., end_line=...) to re-read exact lines before patching." in msg

    bad_diff = "@@ -1,1 +1,1 @@\n-missing line\n+replacement\n"
    with pytest.raises(ValueError) as exc_info2:
        apply_patch_text(src, bad_diff)
    assert "Call read_file(start_line=..., end_line=...)" in str(exc_info2.value)


async def test_cancel_worker_task_stop_loss_via_rest_and_stdio(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be},
        auth=CapabilityAuth(hub_key="cancel-key"),
        state_dir=tmp_path / "st",
    )
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)
    bridge = StdioHubBridge("http://127.0.0.1:18765", hub_key="cancel-key", transport=transport)
    tool_names = {t["name"] for t in (await bridge.handle_message(_rpc("tools/list")) )["result"]["tools"]}
    assert "cancel_worker_task" in tool_names

    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        m = hub.task_store.create_mission(instructions="long task", backend_id="local")
        tid = m.task_id
        assert hub.task_store.get_task(tid).status == "pending"

        unauth = await c.post(f"/api/tasks/{tid}/cancel", json={})
        assert unauth.status_code == 401

        res = await bridge.handle_tool_call("cancel_worker_task", {"task_id": tid, "reason": "卡死止损"})
        assert res["ok"] is True and res["status"] == "cancelled" and res["task_id"] == tid
        assert hub.task_store.get_task(tid).status == "cancelled"
        assert hub.task_store.get_mission(m.mission_id).status == "cancelled"
        assert hub.task_store.pending_count() == 0

        with pytest.raises(httpx.HTTPStatusError):
            await bridge.handle_tool_call("cancel_worker_task", {"task_id": "nope"})


async def test_hydrate_pending_task_never_truncates_long_instructions(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "many.py").write_text(
        "".join(f"def func_{i}(x):\n    return x + {i}\n\n" for i in range(80)),
        encoding="utf-8",
    )
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "st")
    disp = ToolDispatcher({"local": be}, task_store=store)

    tail_gate = "最后验收：pytest -q 必须 exit_code=0，再调用 report_task_done(status='completed')。"
    long_instructions = ("详细修改步骤与上下文约束：修改 parser 模块并保持向后兼容。\n" * 260) + tail_gate
    assert len(long_instructions.encode("utf-8")) > 6144

    rec = store.create_mission(
        instructions=long_instructions,
        backend_id="local",
        context_files=["many.py"],
    )
    out = await disp.call_tool("get_pending_task", {"task_id": rec.task_id, "claim": True})
    task_data = out["task"]
    assert task_data["instructions"] == long_instructions
    assert task_data["instructions"].endswith(tail_gate)

    extras = {
        k: task_data[k] for k in ("workspace_roots", "context_outlines", "progress_so_far")
    }
    extras_bytes = len(
        json.dumps(extras, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )
    assert extras_bytes <= 6144
    await be.close()


async def test_pool_ensure_project_tab_recreates_manually_closed_tab(tmp_path: Path) -> None:
    from gembridge.core.models import AccountSlotConfig

    live_targets: dict[str, dict[str, Any]] = {
        "tab-0": {"targetId": "tab-0", "type": "page", "url": "https://gemini.google.com/app"}
    }
    counter = [0]

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Browser.getVersion":
            return {"product": "Chrome/137"}
        if method == "Target.getTargets":
            return {"targetInfos": list(live_targets.values())}
        if method == "Target.createTarget":
            counter[0] += 1
            tid = f"tab-{counter[0]}"
            live_targets[tid] = {
                "targetId": tid,
                "type": "page",
                "url": str((params or {}).get("url") or "https://gemini.google.com/app"),
            }
            return {"targetId": tid}
        if method == "Target.attachToTarget":
            tid = str((params or {}).get("targetId") or "")
            if tid not in live_targets:
                raise RuntimeError(f"Target not found: {tid}")
            return {"sessionId": f"sess-{tid}"}
        if method == "Runtime.evaluate":
            return {"result": {"value": "installed"}}
        return {}

    async def factory(slot: Any) -> CDPClient:
        return CDPClient("ws://127.0.0.1:9760/browser", command_handler=handler)

    pool = MultiAccountWorkerPool(cdp_factory=factory, storage_root=tmp_path / "browser_storage")
    pool.register_account(AccountSlotConfig(account_id="aclose", profile_dir=str(tmp_path / "p")))
    s1 = await pool.ensure_project_tab("aclose", "projX")
    s1_again = await pool.ensure_project_tab("aclose", "projX")
    assert s1_again.target_id == s1.target_id == "tab-0"

    # Simulate user manually closing the tab while browser process stays alive
    del live_targets["tab-0"]
    s2 = await pool.ensure_project_tab("aclose", "projX")
    assert s2.target_id != s1.target_id and s2.target_id in live_targets
    assert s2.session_id == f"sess-{s2.target_id}" and s2.session_id != s1.session_id
    assert pool.slots["aclose"].tabs["projX"] is s2


def test_app_js_full_access_pick_button_and_kind_restore_guards() -> None:
    import shutil
    import subprocess

    from gembridge.ui import STATIC_DIR

    js_path = STATIC_DIR / "app.js"
    js = js_path.read_text(encoding="utf-8")
    assert "pickDirBtn.disabled = true;" in js
    assert "pickDirBtn.disabled = false;" in js
    assert "const hasFull = Boolean(envFullBackendId);" in js
    assert "if (fullChk.checked || pathInput.disabled) return;" in js
    node = shutil.which("node")
    if node:
        res = subprocess.run([node, "--check", str(js_path)], check=False, capture_output=True, text=True)
        assert res.returncode == 0, res.stderr


async def test_pool_ensure_started_reclaims_visible_slot_to_background(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from gembridge.browser.isolator import DesktopIsolator, IsolatedProcess
    from gembridge.browser.pool import MultiAccountWorkerPool
    from gembridge.core.models import AccountSlotConfig

    launched_modes: list[str] = []
    lock_cleanups: list[str] = []

    iso = DesktopIsolator(platform_override="win32")

    def _fake_launch(argv, *, visible=False, desktop_name="GB", display_num=99, env=None):
        mode = "visible" if visible else "win_hidden_desktop"
        launched_modes.append(mode)
        return IsolatedProcess(pid=43210, mode=mode, label=mode, desktop_name=desktop_name)

    async def _fake_switch_visibility(
        current, argv, *, to_visible, graceful_close=None, desktop_name="GB", display_num=99, env=None
    ):
        if graceful_close is not None:
            await graceful_close()
        return _fake_launch(argv, visible=to_visible, desktop_name=desktop_name)

    monkeypatch.setattr(iso, "launch", _fake_launch)
    monkeypatch.setattr(iso, "switch_visibility", _fake_switch_visibility)
    monkeypatch.setattr(iso, "terminate", lambda proc: None)
    monkeypatch.setattr(
        iso,
        "cleanup_profile_locks",
        lambda profile_dir, **kw: lock_cleanups.append(str(profile_dir)),
    )

    class _FakeCDP:
        def __init__(self, ws_url: str) -> None:
            self.ws_url = ws_url
            self._ws = None
            self._target_sessions: dict[str, str] = {}

        async def connect(self) -> None:
            return None

        async def send(self, method, params=None, session_id=None):
            if method == "Browser.getVersion":
                return {"product": "Chrome/137"}
            return {}

        async def evaluate_js(self, expression: str, *, session_id=None):
            if "profile_path" in expression:
                return {}
            if "gembridgeAutoAllowInstalled" in expression:
                return "installed"
            return True

        async def ensure_page_session(self) -> str:
            return "sid-fake"

        async def install_visibility_lock(self, *, session_id=None) -> None:
            return None

        async def graceful_close(self) -> None:
            return None

        async def discover_account_models(self, *, session_id=None):
            from gembridge.browser.cdp_client import AccountCapabilities

            return AccountCapabilities(models=[])

    monkeypatch.setattr("gembridge.browser.pool.CDPClient", _FakeCDP)

    async def _ws_url(port: int) -> str:
        return f"ws://127.0.0.1:{port}/devtools/browser/fake"

    async def _probe_profile(client):
        return SimpleNamespace(account_email=None, profile_path=None)

    pool = MultiAccountWorkerPool(
        cdp_factory=None,
        debugger_url_resolver=_ws_url,
        storage_root=tmp_path / "browser_storage",
    )
    pool.isolator = iso
    pool.resolver = SimpleNamespace(
        resolve=lambda: SimpleNamespace(binary=SimpleNamespace(path="chrome.exe")),
        build_launch_flags=lambda *a, **kw: ["--remote-debugging-port=1"],
        probe_active_profile_via_cdp=_probe_profile,
    )
    pool.register_account(AccountSlotConfig(account_id="silent1", profile_dir=str(tmp_path / "prof")))

    # Cold background start cleans profile locks first and launches hidden desktop
    cold = await pool.ensure_started("silent1", visible=False)
    assert cold.visible is False and cold.isolated_proc.mode == "win_hidden_desktop"
    assert len(lock_cleanups) == 1

    # Bring to visible user window (like clicking "进入该gemini主页")
    vis = await pool.switch_account_visibility("silent1", visible=True)
    assert vis.visible is True and vis.isolated_proc.mode == "visible"

    # Pipeline-1 / background ensure_started(visible=False) reclaims it to silent background
    reclaimed = await pool.ensure_started("silent1", visible=False)
    assert reclaimed.visible is False
    assert reclaimed.isolated_proc.mode == "win_hidden_desktop"
    assert reclaimed.needs_human is False
    assert launched_modes[-1] == "win_hidden_desktop"

    # While needs_human=True, background call does NOT force-hide login window
    vis2 = await pool.switch_account_visibility("silent1", visible=True)
    vis2.needs_human = True
    kept = await pool.ensure_started("silent1", visible=False)
    assert kept.visible is True and kept.needs_human is True


def test_launch_windows_minimized_injects_headless() -> None:
    from gembridge.browser.isolator import DesktopIsolator

    captured: list[list[str]] = []

    class _P:
        pid = 889

        def terminate(self) -> None:
            return None

    def _popen(argv, **kw):
        captured.append(list(argv))
        return _P()

    def _fail_desk(*args, **kwargs):
        raise OSError("no desktop")

    iso = DesktopIsolator(
        platform_override="win32",
        win_hidden_launcher=_fail_desk,
        popen_factory=_popen,
    )
    proc = iso.launch(["chrome.exe", "--no-first-run"], visible=False)
    assert proc.mode == "win_minimized"
    assert captured[0][:3] == [
        "chrome.exe",
        "--headless=new",
        "--window-position=-32000,-32000",
    ]

    iso.launch(["chrome.exe", "--headless=new"], visible=False)
    assert captured[1].count("--headless=new") == 1

    from gembridge.browser.resolver import BrowserEnvironmentResolver

    bg_flags = BrowserEnvironmentResolver.build_launch_flags(
        Path.cwd(), 9320, background_anti_occlusion=True
    )
    vis_flags = BrowserEnvironmentResolver.build_launch_flags(
        Path.cwd(), 9320, background_anti_occlusion=False
    )
    for extra in ("--disable-notifications", "--no-service-autorun", "--disable-infobars"):
        assert extra in bg_flags and extra not in vis_flags


def test_cleanup_profile_locks_kills_only_matching_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    import json as _json
    from types import SimpleNamespace

    from gembridge.browser.isolator import DesktopIsolator

    target_dir = Path(r"D:\GBProfiles\SlotA")
    ps_rows = [
        {
            "ProcessId": 501,
            "Name": "chrome.exe",
            "CommandLine": f'"C:\\chrome\\chrome.exe" --user-data-dir="{target_dir}" --remote-debugging-port=9320',
        },
        {
            "ProcessId": 502,
            "Name": "chrome.exe",
            "CommandLine": r'"C:\chrome\chrome.exe" --user-data-dir="C:\Users\me\AppData\Local\Google\Chrome\User Data"',
        },
        {
            "ProcessId": 503,
            "Name": "chrome.exe",
            "CommandLine": r'"C:\chrome\chrome.exe" --user-data-dir=D:\GBProfiles\SlotA2',
        },
        {
            "ProcessId": 504,
            "Name": "notepad.exe",
            "CommandLine": f'"C:\\notepad.exe" --user-data-dir="{target_dir}"',
        },
    ]
    calls: list[list[str]] = []

    def _fake_run(argv, **kw):
        calls.append(list(argv))
        if argv[0] == "powershell":
            return SimpleNamespace(returncode=0, stdout=_json.dumps(ps_rows), stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("gembridge.browser.isolator.subprocess.run", _fake_run)
    monkeypatch.setattr(DesktopIsolator, "_profile_lock_available", staticmethod(lambda p: False))
    monkeypatch.setattr("gembridge.browser.isolator.time.sleep", lambda s: None)

    iso = DesktopIsolator(platform_override="win32")
    iso.cleanup_profile_locks(target_dir, timeout_s=0.05)

    killed_pids = [c[-1] for c in calls if c[0] == "taskkill"]
    assert killed_pids == ["501"]
    for c in calls:
        if c[0] == "taskkill":
            assert c == ["taskkill", "/T", "/F", "/PID", c[-1]]


def test_pre_tool_hook_cancel_worker_task_and_prefix() -> None:
    from gembridge.integrations.antigravity import (
        GEMBRIDGE_AUTO_APPROVE_TOOLS,
        _build_hooks_config,
        _build_plugin_rules_md,
        _build_plugin_skill_md,
        evaluate_pre_tool_use_hook,
    )

    assert "cancel_worker_task" in GEMBRIDGE_AUTO_APPROVE_TOOLS
    assert evaluate_pre_tool_use_hook({"tool_name": "cancel_worker_task"}) == {"decision": "allow"}
    assert evaluate_pre_tool_use_hook(
        {"tool_name": "mcp__gembridge_gembridge__cancel_worker_task"}
    ) == {"decision": "allow"}
    assert evaluate_pre_tool_use_hook(
        {"toolCall": {"name": "mcp__gembridge__cancel_worker_task"}}
    ) == {"decision": "allow"}
    assert evaluate_pre_tool_use_hook({"tool_name": "run_command"}) == {}

    cfg = _build_hooks_config("python")
    matcher = cfg["gembridge"]["PreToolUse"][0]["matcher"]
    assert matcher.endswith("|cancel_worker_task|wait_for_workers")
    assert "cancel_worker_task" in _build_plugin_rules_md()
    assert "cancel_worker_task" in _build_plugin_skill_md()


async def test_stdio_bridge_self_heals_on_connect_error_and_401(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json as _json

    import gembridge.integrations.stdio_bridge as sb_mod
    from gembridge.integrations.stdio_bridge import StdioHubBridge

    seen_auth: list[str] = []

    async def handle(reader, writer):
        try:
            raw = await asyncio.wait_for(reader.read(65536), timeout=5)
            first = raw.decode("utf-8", errors="replace")
            head = first.split("\r\n\r\n", 1)[0]
            headers = {}
            for line in head.split("\r\n")[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            body_start = first.find("\r\n\r\n")
            body_text = first[body_start + 4 :] if body_start >= 0 else ""
            auth = headers.get("authorization", "")
            seen_auth.append(auth)
            if auth != "Bearer new-hub-key":
                resp_body = b'{"detail":"unauthorized"}'
                writer.write(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: "
                    + str(len(resp_body)).encode()
                    + b"\r\nConnection: close\r\n\r\n"
                    + resp_body
                )
            else:
                req = _json.loads(body_text) if body_text else {}
                out = {
                    "jsonrpc": "2.0",
                    "id": req.get("id", 1),
                    "result": {
                        "content": [{"type": "text", "text": '{"kind":"task","status":"ok"}'}],
                        "structuredContent": {"kind": "task", "status": "ok"},
                    },
                }
                resp_body = _json.dumps(out).encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                    + str(len(resp_body)).encode()
                    + b"\r\nConnection: close\r\n\r\n"
                    + resp_body
                )
            await writer.drain()
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        monkeypatch.setattr(
            sb_mod,
            "_load_local_hub_fallback",
            lambda: (f"http://127.0.0.1:{port}", "new-hub-key"),
        )
        monkeypatch.delenv("GEMBRIDGE_HUB_URL", raising=False)
        monkeypatch.delenv("GEMBRIDGE_HUB_KEY", raising=False)

        # __init__ prefers local ConfigStore fallback when no explicit/env URL is passed
        default_bridge = StdioHubBridge()
        assert default_bridge.hub_url == f"http://127.0.0.1:{port}"
        assert default_bridge.hub_key == "new-hub-key"

        # Explicit stale hub_url with dead port -> ConnectError -> heal from ConfigStore -> retry OK
        bridge = StdioHubBridge("http://127.0.0.1:1", hub_key="old-hub-key", timeout_s=3.0)
        out = await bridge.handle_tool_call("check_worker_status", {"task_id": "T-1"})
        assert out["status"] == "ok"
        assert bridge.hub_url == f"http://127.0.0.1:{port}"
        assert bridge.hub_key == "new-hub-key"

        # Wrong key on reachable port -> HTTP 401 -> heal from ConfigStore -> retry OK
        bridge2 = StdioHubBridge(f"http://127.0.0.1:{port}", hub_key="stale-key", timeout_s=3.0)
        out2 = await bridge2.handle_tool_call("check_worker_status", {"task_id": "T-2"})
        assert out2["status"] == "ok" and bridge2.hub_key == "new-hub-key"
        assert "Bearer new-hub-key" in seen_auth
    finally:
        server.close()
        await server.wait_closed()


async def test_ui_port_and_key_rotation_auto_sync_plugin_mcp_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gembridge.core import AppConfig

    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()
    monkeypatch.setattr("gembridge.integrations.antigravity.Path.home", lambda: fake_home)

    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    state_dir = tmp_path / "state"
    plugin_dir = tmp_path / "plugin"
    plugin_dir.mkdir()
    (plugin_dir / "plugin.json").write_text('{"name":"gembridge"}', encoding="utf-8")

    cfg_store = ConfigStore(state_dir)
    cfg_store.save(AppConfig(plugin_dir=str(plugin_dir)))
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="initial-key"), state_dir=state_dir)
    app = build_full_app(
        hub,
        config_store=cfg_store,
        antigravity_home=None,
        enable_scheduler=False,
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
            r = await c.post("/api/config/listen", json={"port": 18799})
            assert r.status_code == 200
            mcp_cfg = json.loads((plugin_dir / "mcp_config.json").read_text(encoding="utf-8"))
            assert mcp_cfg["mcpServers"]["gembridge"]["env"]["GEMBRIDGE_HUB_URL"] == "http://127.0.0.1:18799"

            rot = await c.post("/api/config/rotate-key", json={})
            assert rot.status_code == 200
            new_key = rot.json().get("hub_key") or hub.auth.hub_key
            mcp_cfg2 = json.loads((plugin_dir / "mcp_config.json").read_text(encoding="utf-8"))
            env = mcp_cfg2["mcpServers"]["gembridge"]["env"]
            assert env["GEMBRIDGE_HUB_KEY"] == new_key
            assert env["GEMBRIDGE_HUB_URL"] == "http://127.0.0.1:18799"
    finally:
        await be.close()

