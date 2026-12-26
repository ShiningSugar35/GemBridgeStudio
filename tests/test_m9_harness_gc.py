"""M9 regression tests: silent selectors, tab rotation, gates, event wait, and Auto-GC."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from gembridge.backends import LocalBackend
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.browser.resolver import BrowserEnvironmentResolver
from gembridge.browser.usage_ops import refresh_due_usage
from gembridge.core import AppConfig, WorkspaceRoot
from gembridge.core.snapshots import CASSnapshotStore
from gembridge.gateway import CapabilityAuth, GemBridgeHub, create_app
from gembridge.gateway.tools import ChangesetConflictError, TaskRuntimeStore, ToolDispatcher
from gembridge.integrations import StdioHubBridge
from gembridge.ui import ConfigStore


def _rpc(method: str, params: dict | None = None, req_id: int = 1) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


async def _capture_cdp_js(method_name: str, monkeypatch: pytest.MonkeyPatch) -> str:
    from gembridge.browser.cdp_client import CDPClient

    captured: list[str] = []

    async def fake_eval(self, expression: str, *, session_id: str | None = None) -> Any:
        captured.append(expression)
        if method_name == "discover_account_models":
            return {"models": [{"label": "Gemini Pro", "thinking_tiers": []}]}
        return {"ok": True, "text": "72%"}

    monkeypatch.setattr(CDPClient, "evaluate_js", fake_eval)
    cdp = CDPClient("ws://127.0.0.1:1/ws")
    await getattr(cdp, method_name)()
    return captured[-1]


def _run_js_in_node(script: str) -> dict[str, Any]:
    node = shutil.which("node")
    if not node:
        pytest.skip("node not available for JS execution test")
    res = subprocess.run(
        [node, "-e", script],
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=20,
    )
    assert res.returncode == 0, res.stderr
    return json.loads(res.stdout.strip().splitlines()[-1])


async def test_flags_and_model_and_usage_js_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    bg_flags = BrowserEnvironmentResolver.build_launch_flags(
        Path.cwd(), 9333, background_anti_occlusion=True
    )
    vis_flags = BrowserEnvironmentResolver.build_launch_flags(
        Path.cwd(), 9333, background_anti_occlusion=False
    )
    assert "--do-not-de-elevate" in bg_flags and "--do-not-de-elevate" not in vis_flags

    model_js = await _capture_cdp_js("discover_account_models", monkeypatch)
    assert "BAD_LABELS" in model_js and "'upload'" in model_js and "'delete'" in model_js
    assert "triggers[0]" not in model_js
    assert 'button[aria-haspopup="menu"]' not in model_js

    labels_js = json.dumps(
        [
            "Gemini Pro",
            "upload",
            "push_pin",
            "edit",
            "delete",
            "share",
            "more_vert",
            "mark_chat_unread",
            "settings",
            "✓ ✓",
            "Copy code",
            "Gemini Flash",
        ],
        ensure_ascii=True,
    )
    harness = f"""
const BAD_LABELS = new Set(["upload", "push_pin", "edit", "delete", "share", "more_vert", "mark_chat_unread", "report", "flag", "content_copy", "thumb_up", "thumb_down", "close", "settings"]);
const rawItems = {labels_js};
function makeEl(label) {{
  return {{
    innerText: label,
    tagName: 'DIV',
    getAttribute: (k) => k === 'aria-label' ? label : null,
    closest: () => null,
    querySelectorAll: (q) => q.includes('thinking') ? [] : [],
  }};
}}
const menuItems = rawItems.map(makeEl);
global.document = {{
  querySelectorAll: (sel) => sel.includes('data-model-option') ? menuItems : [],
  querySelector: () => null,
  dispatchEvent: () => {{}},
}};
global.KeyboardEvent = class {{}};
(async () => {{
  const result = await (async () => {{
    const code = {json.dumps(model_js)};
    return eval(code);
  }})();
  console.log(JSON.stringify({{ labels: result.models.map((m) => m.label) }}));
}})();
"""
    out = _run_js_in_node(harness)
    assert out["labels"] == ["Gemini Pro", "Gemini Flash"]

    usage_js = await _capture_cdp_js("fetch_usage_limits", monkeypatch)
    assert '[role="menuitem"],[role="option"],[role="tab"],button' in usage_js
    assert ",a" not in usage_js
    assert "el.tagName === 'A'" in usage_js and "closest('a[href]')" in usage_js

    usage_harness = f"""
global.setTimeout = (cb) => {{ cb(); return 0; }};
global.KeyboardEvent = class {{}};
const state = {{ href: 'https://gemini.google.com/app', clicked: [] }};
function mk(tag, label, insideA) {{
  const self = {{
    tagName: tag,
    innerText: label,
    getAttribute: () => label,
    closest: (sel) => {{
      if (sel.includes('a[href]')) return insideA ? insideA : null;
      if (sel.includes('dialog')) return self.innerText.startsWith('Usage limits\\n') ? dialogEl : null;
      return null;
    }},
    click: () => {{ state.clicked.push(label + ':' + tag); }},
  }};
  return self;
}}
const realLink = mk('A', 'Usage limits', null);
const linkClick = realLink.click;
realLink.click = () => {{ state.href = 'https://gemini.google.com/app?navigated=1'; linkClick(); }};
const nestedBtn = mk('BUTTON', 'Usage limits', realLink);
const settingsBtn = mk('BUTTON', 'Settings', null);
const usageBtn = mk('BUTTON', 'Usage limits', null);
const dialogEl = {{
  tagName: 'DIV',
  innerText: 'Usage limits\\n72% used',
  getAttribute: () => '',
  closest: () => null,
}};
const closeBtn = mk('BUTTON', 'Close', null);
global.location = state;
global.document = {{
  body: {{ innerText: '' }},
  dispatchEvent: () => {{}},
  querySelectorAll: (sel) => {{
    if (sel.includes(',a')) throw new Error('selector queries <a> tag: ' + sel);
    if (sel.startsWith('[role="menuitem"]')) return [realLink, nestedBtn, usageBtn];
    if (sel.includes('Close')) return [];
    if (sel.includes('button,[role="button"]')) return [realLink, settingsBtn];
    if (sel.includes('dialog')) return [dialogEl];
    return [];
  }},
}};
(async () => {{
  const result = await eval({json.dumps(usage_js)});
  console.log(JSON.stringify({{ result, href: state.href, clicked: state.clicked }}));
}})();
"""
    uout = _run_js_in_node(usage_harness)
    assert uout["href"] == "https://gemini.google.com/app"
    assert uout["result"]["ok"] is True and uout["result"]["found_item"] is True
    assert "Usage limits:BUTTON" in uout["clicked"]


async def test_refresh_due_usage_skips_busy_accounts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import gembridge.browser.usage_ops as uops

    pool = MultiAccountWorkerPool(storage_root=tmp_path)
    from gembridge.core.models import AccountSlotConfig

    for aid in ("busy", "idle"):
        s = pool.register_account(AccountSlotConfig(account_id=aid, label=aid))
        s.cdp_client = object()
        s.hibernated = False

    called: list[str] = []

    async def fake_refresh(p, aid, *, wake_if_hibernated=False):
        called.append(aid)
        return SimpleNamespace(ok=True)

    monkeypatch.setattr(uops, "refresh_usage", fake_refresh)
    refreshed = await refresh_due_usage(pool, force=True, busy_accounts={"busy"})
    assert called == ["idle"] and refreshed == ["idle"]
    called.clear()
    all_r = await refresh_due_usage(pool, force=True)
    assert set(called) == {"busy", "idle"} and len(all_r) == 2


async def test_report_task_done_acceptance_gate(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "check.py").write_text(
        "import pathlib, sys\n"
        "sys.exit(0 if (pathlib.Path(__file__).parent / 'flag.txt').read_text(encoding='utf-8').strip() == 'PASS' else 7)\n",
        encoding="utf-8",
    )
    (ws / "flag.txt").write_text("NO\n", encoding="utf-8")
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "st")
    disp = ToolDispatcher({"local": be}, task_store=store)

    rec = store.create_mission(
        instructions="write flag",
        backend_id="local",
        acceptance_command=f'"{sys.executable}" check.py',
    )
    store.claim_pending_task(task_id=rec.task_id, worker_slot="acct-a", claim=True)

    out1 = await disp.call_tool("report_task_done", {"task_id": rec.task_id, "status": "completed"})
    assert out1["status"] == "verification_failed" and out1["accepted"] is False
    assert out1["exit_code"] != 0 and out1["task_id"] == rec.task_id
    assert "Acceptance gate failed" in out1["message"]
    assert store.get_task(rec.task_id).status == "running"
    assert store.get_receipt(rec.task_id) is None

    (ws / "flag.txt").write_text("PASS\n", encoding="utf-8")
    out2 = await disp.call_tool("report_task_done", {"task_id": rec.task_id, "status": "completed"})
    assert out2["status"] == "completed"
    assert store.get_task(rec.task_id).status == "completed"
    assert store.get_receipt(rec.task_id) is not None
    await be.close()


async def test_scope_paths_and_concurrent_write_locks(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    (ws / "src").mkdir(parents=True)
    (ws / "docs").mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "st")
    disp = ToolDispatcher({"local": be}, task_store=store)

    a = store.create_mission(instructions="A", backend_id="local", scope_paths=["src"])
    b = store.create_mission(instructions="B", backend_id="local", scope_paths=["docs"])
    c = store.create_mission(instructions="C", backend_id="local")
    store.claim_pending_task(task_id=a.task_id, worker_slot="acct-a", claim=True)
    store.claim_pending_task(task_id=b.task_id, worker_slot="acct-b", claim=True)
    store.claim_pending_task(task_id=c.task_id, worker_slot="acct-c", claim=True)

    with pytest.raises(PermissionError, match="outside assigned task scope_paths"):
        await disp.call_tool(
            "apply_changeset",
            {"task_id": a.task_id, "operations": [{"op": "write", "path": "docs/hack.txt", "content": "x"}]},
        )
    ok_a = await disp.call_tool(
        "apply_changeset",
        {"task_id": a.task_id, "operations": [{"op": "write", "path": "src/a.py", "content": "a=1\n"}]},
    )
    assert ok_a["task_id"] == a.task_id

    # C (no scope_paths) tries to edit path inside running B's scope_paths -> write lock conflict
    with pytest.raises(ChangesetConflictError, match="currently locked by concurrent running task"):
        await disp.call_tool(
            "apply_changeset",
            {"task_id": c.task_id, "operations": [{"op": "write", "path": "docs/d1.txt", "content": "d"}]},
        )
    # C tries to edit file already modified by running A in A's ledger -> ledger lock conflict
    with pytest.raises(ChangesetConflictError, match="currently locked by concurrent running task"):
        await disp.call_tool(
            "apply_changeset",
            {"task_id": c.task_id, "operations": [{"op": "write", "path": "src/a.py", "content": "a=2\n"}]},
        )
    # Once B completes (no longer running), its scope no longer locks docs/
    store.complete_task(b.task_id, status="completed", summary="b done")
    ok_c = await disp.call_tool(
        "apply_changeset",
        {"task_id": c.task_id, "operations": [{"op": "write", "path": "docs/d1.txt", "content": "d\n"}]},
    )
    assert ok_c["task_id"] == c.task_id
    await be.close()


async def test_wait_for_workers_event_wake_and_delegate_wait_timeout(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be}, auth=CapabilityAuth(hub_key="wait-key"), state_dir=tmp_path / "state"
    )
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as raw_client:
        m = hub.task_store.create_mission(instructions="long task", backend_id="local", title="waited")
        # Unauthenticated request rejected by hub validation
        unauth = await raw_client.post("/api/tasks/wait", json={"task_ids": [m.task_id]})
        assert unauth.status_code == 401

        bridge = StdioHubBridge("http://127.0.0.1:18765", hub_key="wait-key", transport=transport)
        tools_msg = await bridge.handle_message(_rpc("tools/list"))
        names = {t["name"] for t in tools_msg["result"]["tools"]}
        assert "wait_for_workers" in names and len(names) == 7
        wf_spec = next(t for t in tools_msg["result"]["tools"] if t["name"] == "wait_for_workers")
        assert wf_spec["annotations"]["readOnlyHint"] is True
        assert wf_spec["inputSchema"]["properties"]["task_ids"]["minItems"] == 1

        async def complete_after_delay() -> None:
            await asyncio.sleep(0.15)
            hub.task_store.complete_task(m.task_id, status="completed", summary="verified summary")

        bg = asyncio.create_task(complete_after_delay())
        t0 = time.monotonic()
        out = await bridge.handle_tool_call(
            "wait_for_workers", {"task_ids": [m.mission_id], "timeout_s": 30}
        )
        elapsed = time.monotonic() - t0
        await bg
        assert elapsed < 2.0  # Event woke immediately instead of waiting 30s
        assert out["all_done"] is True and out["tasks"][0]["status"] == "completed"
        assert out["tasks"][0]["receipt"]["summary"] == "verified summary"

        # Immediate return for already-completed IDs
        t1 = time.monotonic()
        again = await bridge.handle_tool_call(
            "wait_for_workers", {"task_ids": [m.task_id], "timeout_s": 30}
        )
        assert time.monotonic() - t1 < 0.5 and again["all_done"] is True

        # Timeout path returns status summary with timed_out True
        pend = hub.task_store.create_mission(instructions="never done", backend_id="local")
        t2 = time.monotonic()
        tw = await hub.task_store.wait_for_tasks([pend.task_id], timeout_s=0.2)
        assert 0.15 <= time.monotonic() - t2 < 2.0
        assert tw["all_done"] is False and tw["timed_out"] is True

        # delegate_to_gemini(wait_timeout_s=5) auto-blocks and returns receipt on completion
        async def complete_next_dispatched() -> None:
            target_tid = None
            for _ in range(50):
                for cap in hub.task_store.pending_tasks():
                    if cap.instructions == "auto wait task":
                        target_tid = cap.task_id
                        break
                if target_tid:
                    break
                await asyncio.sleep(0.05)
            assert target_tid is not None
            await asyncio.sleep(0.1)
            hub.task_store.complete_task(target_tid, status="completed", summary="auto-done")

        bg2 = asyncio.create_task(complete_next_dispatched())
        t3 = time.monotonic()
        d_out = await bridge.handle_tool_call(
            "delegate_to_gemini",
            {
                "instructions": "auto wait task",
                "wait_timeout_s": 5,
                "acceptance_command": "python -c \"exit(0)\"",
                "scope_paths": ["src"],
            },
        )
        await bg2
        assert time.monotonic() - t3 < 3.0
        assert d_out["all_done"] is True and d_out["tasks"][0]["status"] == "completed"
        assert d_out["receipt"]["summary"] == "auto-done"
    await be.close()


async def test_tab_rotation_and_recent_project_digest(tmp_path: Path) -> None:
    from gembridge.core.models import AccountSlotConfig

    live_targets: dict[str, dict[str, Any]] = {}
    closed_targets: list[str] = []
    counter = [0]

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Browser.getVersion":
            return {"product": "Chrome/137"}
        if method == "Target.getTargets":
            return {"targetInfos": list(live_targets.values())}
        if method == "Target.createTarget":
            counter[0] += 1
            tid = f"rot-tab-{counter[0]}"
            live_targets[tid] = {"targetId": tid, "type": "page", "url": "https://gemini.google.com/app"}
            return {"targetId": tid}
        if method == "Target.closeTarget":
            tid = str((params or {}).get("targetId") or "")
            closed_targets.append(tid)
            live_targets.pop(tid, None)
            return {}
        if method == "Target.attachToTarget":
            return {"sessionId": f"s-{params['targetId']}"}
        if method == "Runtime.evaluate":
            return {"result": {"value": "installed"}}
        return {}

    async def factory(slot: Any) -> Any:
        from gembridge.browser.cdp_client import CDPClient

        return CDPClient("ws://127.0.0.1:9777/b", command_handler=handler)

    pool = MultiAccountWorkerPool(
        cdp_factory=factory,
        max_tab_tool_calls=5,
        max_tab_tasks=2,
        storage_root=tmp_path,
    )
    pool.register_account(AccountSlotConfig(account_id="a1", profile_dir=str(tmp_path / "p1")))
    t1 = await pool.ensure_project_tab("a1", "proj")
    pool.record_tab_activity("a1", "proj", tool_calls_delta=4)
    same = await pool.ensure_project_tab("a1", "proj")
    assert same.target_id == t1.target_id

    pool.record_tab_activity("a1", "proj", tool_calls_delta=1)
    t2 = await pool.ensure_project_tab("a1", "proj")
    assert t2.target_id != t1.target_id and t1.target_id in closed_targets and t1.target_id not in live_targets
    assert t2.tool_calls == 0

    pool.record_tab_activity("a1", "proj", task_completed=True)
    pool.record_tab_activity("a1", "proj", task_completed=True)
    t3 = await pool.ensure_project_tab("a1", "proj")
    assert t3.target_id != t2.target_id and t3.completed_tasks == 0

    # Do not rotate while another task for same project+account is currently running
    pool.running_task_provider = lambda: [
        SimpleNamespace(account_id="a1", project_id="proj", status="running")
    ]
    pool.record_tab_activity("a1", "proj", tool_calls_delta=99)
    t3_kept = await pool.ensure_project_tab("a1", "proj")
    assert t3_kept.target_id == t3.target_id
    pool.running_task_provider = None

    # recent_project_digest on get_pending_task
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "st")
    disp = ToolDispatcher({"local": be}, task_store=store)
    done_ids = []
    for i in range(4):
        r = store.create_mission(
            instructions=f"step {i}", backend_id="local", project_id="proj", title=f"T{i}"
        )
        store.get_or_create_ledger(r.task_id).record_file_change(
            f"f{i}.py", pre_sha256=None, post_sha256=f"{i:064x}", bytes_after=10
        )
        store.complete_task(r.task_id, status="completed", summary=f"summary {i}")
        done_ids.append(r.task_id)
    other = store.create_mission(instructions="other", backend_id="local", project_id="other", title="Other")
    store.complete_task(other.task_id, status="completed", summary="other done")
    new_r = store.create_mission(instructions="next", backend_id="local", project_id="proj")

    out = await disp.call_tool("get_pending_task", {"task_id": new_r.task_id, "claim": False})
    digest = out["task"]["recent_project_digest"]
    assert len(digest) == 3
    assert [d["task_id"] for d in digest] == [done_ids[3], done_ids[2], done_ids[1]]
    assert all(other.task_id != d["task_id"] for d in digest)
    assert set(digest[0].keys()) == {"task_id", "title", "summary", "files_changed"}
    assert digest[0]["summary"] == "summary 3"
    await be.close()


async def test_restart_zombie_repair_and_prune_history(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    runs = state_dir / "runs"
    s1 = TaskRuntimeStore(state_dir=state_dir)
    m_running = s1.create_mission(instructions="r", backend_id="local")
    s1.claim_pending_task(task_id=m_running.task_id, worker_slot="a1", claim=True)
    m_running.status = "running"
    s1._persist_mission(m_running)

    m_pending = s1.create_mission(instructions="p", backend_id="local")
    m_done = s1.create_mission(instructions="d", backend_id="local")
    s1.complete_task(m_done.task_id, status="completed", summary="finished before crash")

    # Simulated process restart: new TaskRuntimeStore over same runs dir
    s2 = TaskRuntimeStore(state_dir=state_dir)
    for m in (s2.get_mission(m_running.mission_id), s2.get_mission(m_pending.mission_id)):
        assert m is not None and m.status == "failed"
        assert m.checkpoints[-1]["action"] == "interrupted_by_restart"
    assert s2.get_task(m_running.task_id) is not None
    assert s2.get_task(m_running.task_id).status == "failed"
    assert s2.get_task(m_pending.task_id).status == "failed"
    disk_raw = json.loads((runs / f"{m_running.mission_id}.json").read_text(encoding="utf-8"))
    assert disk_raw["status"] == "failed"
    assert s2.get_task(m_done.task_id).status == "completed"
    assert s2.get_mission(m_done.mission_id).status == "completed"

    # prune_history(max_terminal=3) removes oldest terminal entries from RAM, dicts and disk
    st_dir = tmp_path / "st3"
    s3 = TaskRuntimeStore(state_dir=st_dir)
    disp3 = ToolDispatcher({}, task_store=s3)
    created_tids = []
    for i in range(6):
        rec = s3.create_mission(instructions=f"t{i}", backend_id="local")
        s3.complete_task(rec.task_id, status="completed", summary=f"s{i}")
        disp3._last_tool_call_at[rec.task_id] = float(i)
        created_tids.append(rec.task_id)
    assert len(s3.list_missions()) == 6
    removed = s3.prune_history(max_terminal=3)
    assert removed == 3
    assert len(s3.list_missions()) == 3
    for old_tid in created_tids[:3]:
        assert s3.get_task(old_tid) is None
        assert old_tid not in s3._tasks and old_tid not in s3._ledgers and old_tid not in s3._receipts
        assert old_tid not in disp3._last_tool_call_at
        assert not (st_dir / "runs" / f"task_{old_tid}.json").exists()
    assert len(list((st_dir / "runs").glob("mission_*.json"))) == 3
    assert len(list((st_dir / "runs").glob("task_*.json"))) == 3
    remaining_tids = {m.task_id for m in s3.list_missions()}
    assert remaining_tids == set(created_tids[3:])


def test_cleanup_stale_login_profiles_and_cas_prune(tmp_path: Path) -> None:
    from gembridge.browser.account_cleanup import cleanup_stale_login_profiles

    storage = tmp_path / "storage"
    proots = storage / "profiles"
    for name in ("login-old", "login-active", "login-recent", "normal-account"):
        (proots / name).mkdir(parents=True)
    old_time = time.time() - 7200.0
    os.utime(proots / "login-old", (old_time, old_time))
    os.utime(proots / "login-active", (old_time, old_time))

    removed = cleanup_stale_login_profiles(
        storage, active_dirs={proots / "login-active"}, max_age_s=3600.0
    )
    assert removed == [str(proots / "login-old")]
    assert not (proots / "login-old").exists()
    assert (proots / "login-active").is_dir()
    assert (proots / "login-recent").is_dir()
    assert (proots / "normal-account").is_dir()

    # CAS broken manifest pruning when blob is missing
    ws = tmp_path / "cas_ws"
    ws.mkdir()
    (ws / "a.txt").write_text("v1-content", encoding="utf-8")
    cas = CASSnapshotStore(ws)
    m1 = cas.create_snapshot(["a.txt"])
    digest1 = m1.entries[0].sha256_before
    assert digest1
    cas.blob_path(digest1).unlink()
    n1 = cas.prune_manifests()
    assert n1 == 1 and not (cas.manifests_dir / f"{m1.snapshot_id}.json").exists()

    # prune_manifests(max_manifests) keeps newest N by created order (also same-second timestamps)
    created_sids = []
    for i in range(5):
        (ws / "a.txt").write_text(f"version-{i}", encoding="utf-8")
        created_sids.append(cas.create_snapshot(["a.txt"]).snapshot_id)
    n2 = cas.prune_manifests(max_manifests=2)
    assert n2 == 3
    remaining = {m.snapshot_id for m in cas.list_manifests()}
    assert remaining == set(created_sids[-2:])

    # Automatic prune after _evict_lru evicts an older snapshot's pre-state blob
    ws2 = tmp_path / "cas_lru_ws"
    ws2.mkdir()
    (ws2 / "f.txt").write_text("A" * 600, encoding="utf-8")
    cas2 = CASSnapshotStore(ws2, max_bytes=1024)
    mA = cas2.create_snapshot(["f.txt"])
    assert (cas2.manifests_dir / f"{mA.snapshot_id}.json").is_file()
    (ws2 / "f.txt").write_text("B" * 600, encoding="utf-8")
    mB = cas2.create_snapshot(["f.txt"])
    assert not (cas2.manifests_dir / f"{mA.snapshot_id}.json").exists()
    assert (cas2.manifests_dir / f"{mB.snapshot_id}.json").is_file()
    (ws2 / "f.txt").write_text("C" * 600, encoding="utf-8")
    cas2.rollback(mB.snapshot_id)
    assert (ws2 / "f.txt").read_text(encoding="utf-8") == "B" * 600


async def test_app_defaults_and_health_active_missions_and_hibernate_guard(tmp_path: Path) -> None:
    from gembridge.gateway.scheduler import BackgroundMissionScheduler

    assert AppConfig().idle_hibernate_s == 180
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(tmp_path), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "st")
    pool = MultiAccountWorkerPool(storage_root=tmp_path)
    sched = BackgroundMissionScheduler(hub, pool)
    assert sched.supervise_interval_s == 60.0

    # active_missions in /health counts only queued/running missions
    m1 = hub.task_store.create_mission(instructions="q", backend_id="local")
    m2 = hub.task_store.create_mission(instructions="done", backend_id="local")
    hub.task_store.complete_task(m2.task_id, status="completed")
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        h = (await c.get("/health")).json()
        assert h["active_missions"] == 1

    # hibernate_idle skips busy accounts
    from gembridge.core.models import AccountSlotConfig

    s = pool.register_account(AccountSlotConfig(account_id="busy-p", profile_dir=str(tmp_path / "bp")))
    s.hibernated = False
    s.cdp_client = None
    s.isolated_proc = None
    s.last_active_at = 0.0
    pool.idle_hibernate_s = 1.0
    hib = await pool.hibernate_idle(now=10_000.0, busy_accounts={"busy-p"})
    assert hib == [] and pool.slots["busy-p"].hibernated is False
    hib2 = await pool.hibernate_idle(now=10_000.0)
    assert hib2 == ["busy-p"] and m1.status == "queued"
    await be.close()


async def test_ui_config_defaults_hibernate_not_broken(tmp_path: Path) -> None:
    # Sanity check persisted AppConfig roundtrip with new defaults (ensure_ascii=True JSON)
    cfg_store = ConfigStore(tmp_path / "state")
    cfg = cfg_store.ensure_auth_keys(AppConfig())
    cfg_store.save(cfg)
    raw = json.loads((tmp_path / "state" / "config.json").read_text(encoding="utf-8"))
    assert raw["idle_hibernate_s"] == 180
