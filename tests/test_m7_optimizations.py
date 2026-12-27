"""M7 regression tests: paginated reads, atomic multi-root CAS, bg tasks, P1/P2 tools, protocol."""

from __future__ import annotations

import base64
import json
import os
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

from gembridge.backends import LocalBackend
from gembridge.browser import MultiAccountWorkerPool
from gembridge.browser.usage import (
    build_usage_snapshot,
    is_usage_exhausted,
    parse_usage_text,
    usage_used_percent,
)
from gembridge.browser.usage_ops import availability_status, plan_balanced_fanout
from gembridge.core import AccountSlotConfig, AppConfig, TaskCapsule, WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub, create_app
from gembridge.gateway.tools import TaskRuntimeStore, ToolDispatcher
from gembridge.tunnels import get_tunnel_wizard_guides
from gembridge.ui import STATIC_DIR, ConfigStore, build_full_app


def _rpc(method: str, params: dict | None = None, req_id: int = 1) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


def _payload(resp: Any) -> dict:
    res = resp.json()["result"]
    if isinstance(res.get("structuredContent"), dict):
        return res["structuredContent"]
    return json.loads(res["content"][0]["text"])


async def test_read_file_strict_line_pagination_and_read_files(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    lines = [f"line-{i:03d} = {i}\n" for i in range(1, 61)]
    (ws / "big.txt").write_text("".join(lines), encoding="utf-8")
    (ws / "b.txt").write_text("bee\n", encoding="utf-8")
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    store = TaskRuntimeStore(state_dir=tmp_path / "st")
    disp = ToolDispatcher({"local": be}, task_store=store)

    collected: list[str] = []
    start = 1
    guard = 0
    while start is not None and guard < 50:
        guard += 1
        out = await disp.call_tool(
            "read_file", {"path": "big.txt", "start_line": start, "max_bytes": 300, "show_line_numbers": True}
        )
        chunk = out["content"].splitlines()
        assert "actual_end_line" not in out
        assert out["start_line"] == start
        collected.extend(chunk)
        if out["truncated"]:
            assert out["next_start_line"] == out["end_line"] + 1
            assert "Call read_file with start_line=" in out["continuation"]
            start = out["next_start_line"]
        else:
            assert "next_start_line" not in out and "continuation" not in out
            start = None
    plain = [ln.split("|", 1)[1] if "|" in ln else ln for ln in collected]
    assert plain == [ln.rstrip("\n") for ln in lines]

    multi = await disp.call_tool(
        "read_files", {"files": [{"path": "big.txt", "start_line": 1, "end_line": 2}, {"path": "b.txt"}]}
    )
    assert multi["count"] == 2 and "line-001" in multi["files"][0]["content"]
    assert "bee" in multi["files"][1]["content"]
    await be.close()


async def test_multi_root_changeset_failure_rolls_back_all_roots_and_move(tmp_path: Path) -> None:
    root_a, root_b = tmp_path / "a", tmp_path / "b"
    root_a.mkdir()
    root_b.mkdir()
    (root_a / "one.txt").write_text("A0\n", encoding="utf-8")
    (root_b / "two.txt").write_text("B0\n", encoding="utf-8")
    be = LocalBackend(
        [
            WorkspaceRoot(root_id="alpha", path=str(root_a), is_primary=True),
            WorkspaceRoot(root_id="beta", path=str(root_b)),
        ]
    )
    store = TaskRuntimeStore(state_dir=tmp_path / "state")
    disp = ToolDispatcher({"local": be}, task_store=store)

    failing = {
        "operations": [
            {"op": "write", "path": "alpha:one.txt", "content": "A1\n"},
            {"op": "write", "path": "beta:two.txt", "content": "B1\n"},
            {"op": "patch", "path": "alpha:missing.txt", "patch": "x"},
        ]
    }
    with pytest.raises(FileNotFoundError):
        await disp.call_tool("apply_changeset", failing)
    assert (root_a / "one.txt").read_text(encoding="utf-8") == "A0\n"
    assert (root_b / "two.txt").read_text(encoding="utf-8") == "B0\n"

    ok = await disp.call_tool(
        "apply_changeset",
        {
            "operations": [
                {"op": "write", "path": "alpha:one.txt", "content": "A2\n"},
                {"op": "write", "path": "beta:two.txt", "content": "B2\n"},
                {"op": "move", "path": "alpha:one.txt", "destination": "alpha:moved.txt"},
            ]
        },
    )
    assert len(ok["snapshot_ids"]) >= 2 and ok["snapshot_id"] in ok["snapshot_ids"]
    assert (root_a / "moved.txt").is_file() and not (root_a / "one.txt").exists()
    assert "A2" in (root_a / "moved.txt").read_text(encoding="utf-8")
    listed = await disp.call_tool("list_snapshots", {})
    assert {s["snapshot_id"] for s in listed["snapshots"]} >= set(ok["snapshot_ids"])

    rolled = await disp.call_tool("rollback_changeset", {"snapshot_id": ok["snapshot_id"]})
    assert rolled["snapshot_id"] == ok["snapshot_id"]
    assert (root_a / "one.txt").read_text(encoding="utf-8") == "A0\n"
    assert not (root_a / "moved.txt").exists()
    assert (root_b / "two.txt").read_text(encoding="utf-8") == "B0\n"
    await be.close()


async def test_bg_task_tools_end_to_end(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="hub-key")
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "st")
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        url = "/mcp/hub/hub-key"
        py = sys.executable
        start = await c.post(
            url,
            json=_rpc(
                "tools/call",
                {
                    "name": "start_bg_task",
                    "arguments": {
                        "command": f'"{py}" -c "print(\'bg-ok\', flush=True)"'
                    },
                },
            ),
        )
        started = _payload(start)
        tid = started["task_id"]
        output = ""
        for _ in range(60):
            polled = _payload(
                await c.post(
                    url,
                    json=_rpc("tools/call", {"name": "poll_bg_task", "arguments": {"task_id": tid}}),
                )
            )
            output += polled.get("output") or ""
            if polled["state"] in ("completed", "failed", "cancelled"):
                break
            import asyncio

            await asyncio.sleep(0.05)
        assert polled["state"] == "completed" and "bg-ok" in output
        listed = _payload(
            await c.post(url, json=_rpc("tools/call", {"name": "list_bg_tasks", "arguments": {}}))
        )
        assert any(t["task_id"] == tid and t["state"] == "completed" for t in listed["tasks"])

        long_start = _payload(
            await c.post(
                url,
                json=_rpc(
                    "tools/call",
                    {"name": "start_bg_task", "arguments": {"command": f'"{py}" -c "import time; time.sleep(30)"'}},
                ),
            )
        )
        cancelled = _payload(
            await c.post(
                url,
                json=_rpc(
                    "tools/call",
                    {"name": "cancel_bg_task", "arguments": {"task_id": long_start["task_id"]}},
                ),
            )
        )
        assert cancelled["state"] == "cancelled"
    await be.close()


async def test_gateway_serialization_profile_protocol_outline_and_image(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "big.txt").write_text(("中文内容测试 " * 20 + "\n") * 40, encoding="utf-8")
    (ws / "mod.py").write_text(
        "class Foo:\n    def bar(self, x):\n        return x\n\ndef top(a, b=2):\n    return a + b\n",
        encoding="utf-8",
    )
    png_bytes = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAFgwJ/lK3ViQAAAABJRU5ErkJggg=="
    )
    (ws / "pic.png").write_bytes(png_bytes)

    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub(
        {"local": be}, auth=CapabilityAuth(hub_key="hub-key"), state_dir=tmp_path / "state"
    )
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        url = "/mcp/hub/hub-key"
        big = await c.post(
            url,
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"path": "big.txt", "max_bytes": 16384}}),
        )
        res = big.json()["result"]
        assert "structuredContent" not in res
        text = res["content"][0]["text"]
        assert "中文内容测试" in text and "\\u4e2d" not in text

        dev = await c.post(url + "?profile=dev", json=_rpc("tools/list"))
        dev_names = {t["name"] for t in dev.json()["result"]["tools"]}
        assert len(dev_names) == 17
        assert "get_pending_task" not in dev_names and "report_task_done" not in dev_names
        denied = await c.post(
            url + "?profile=dev",
            json=_rpc("tools/call", {"name": "get_pending_task", "arguments": {}}),
        )
        assert "error" in denied.json()

        disc = await c.post(url, json=_rpc("server/discover"))
        dres = disc.json()["result"]
        assert "2026-07-28" in dres["supportedVersions"]
        assert "mcp-session-id" not in disc.headers
        modern_payload = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "clientInfo": {"name": "t", "version": "1"},
                    "clientCapabilities": {},
                }
            },
        }
        modern = await c.post(
            url, json=modern_payload, headers={"MCP-Protocol-Version": "2026-07-28"}
        )
        assert modern.status_code == 200 and len(modern.json()["result"]["tools"]) == 20
        assert "mcp-session-id" not in modern.headers

        badver = await c.post(
            url,
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/list",
                "params": {
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2020-01-01",
                        "clientCapabilities": {},
                    }
                },
            },
        )
        err = badver.json()["error"]
        assert err["code"] == -32022 and "2026-07-28" in err["data"]["supported"]

        outline = await c.post(
            url,
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"path": "mod.py", "mode": "outline"}}),
        )
        od = _payload(outline)
        assert od["language"] == "python"
        assert {"Foo", "Foo.bar", "top"} <= {s["name"] for s in od["symbols"]}

        img = await c.post(
            url,
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"path": "pic.png"}}),
        )
        ir = img.json()["result"]
        assert {"image", "text"} <= {b["type"] for b in ir["content"]}
        image_block = next(b for b in ir["content"] if b["type"] == "image")
        assert image_block["mimeType"] == "image/png"
        assert base64.b64decode(image_block["data"]) == png_bytes
        assert "image_base64" not in (ir.get("structuredContent") or {})
    await be.close()


async def test_search_context_gitignore_and_exec_shell(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / ".gitignore").write_text("*.log\n", encoding="utf-8")
    (ws / "app.py").write_text("alpha = 1\n# before\nneedle = 2\n# after\nomega = 3\n", encoding="utf-8")
    (ws / "secret.log").write_text("needle in ignored log\n", encoding="utf-8")
    (ws / ".hidden.txt").write_text("needle hidden\n", encoding="utf-8")
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    sr = await be.search_text("needle", ".", case_sensitive=True, context_lines=1)
    app_match = next(m for m in sr.matches if m.path.endswith("app.py"))
    assert "# before" in app_match.context_before and "# after" in app_match.context_after
    assert all("secret.log" not in m.path for m in sr.matches)
    sr_hidden = await be.search_text("needle", ".", case_sensitive=True, include_hidden=True)
    assert any(".hidden.txt" in m.path for m in sr_hidden.matches)
    if os.name == "nt":
        res = await be.exec_command("echo hello-cmd", shell="cmd")
        assert res.exit_code == 0 and "hello-cmd" in res.stdout
    with pytest.raises(ValueError):
        await be.exec_command("echo x", shell="not-a-shell")
    await be.close()


def test_usage_parsing_exhaustion_and_balanced_selection(tmp_path: Path) -> None:
    sample = (
        "Usage limits\nCurrent usage\n72% used\nResets in 3 hours\n"
        "Weekly limit\n35% used\nResets Monday"
    )
    parsed = parse_usage_text(sample)
    assert parsed["current_usage"] and "72%" in parsed["current_usage"]
    assert parsed["weekly_limit"] and "35%" in parsed["weekly_limit"]
    snap = build_usage_snapshot(sample)
    assert snap.ok and snap.fetched_at is not None
    assert usage_used_percent("72% used") == 72.0
    assert usage_used_percent("28% left") == 72.0
    assert is_usage_exhausted("100% used") is True
    assert is_usage_exhausted("100% left") is False
    assert is_usage_exhausted("Limit reached for today") is True

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage")
    slot_a = pool.register_account(AccountSlotConfig(account_id="a", label="A"))
    slot_b = pool.register_account(AccountSlotConfig(account_id="b", label="B"))
    assert availability_status(pool) == (True, "")
    slot_a.usage = build_usage_snapshot("Current usage\n100% used\nWeekly limit\n20% used")
    assert availability_status(pool)[0] is True
    slot_b.usage = build_usage_snapshot("Current usage\n100% used\nWeekly limit\n20% used")
    ok, reason = availability_status(pool)
    assert ok is False and "exhausted" in reason

    slot_b.usage = build_usage_snapshot("Current usage\n80% used\nWeekly limit\n20% used")
    slot_a.usage = build_usage_snapshot("Current usage\n10% used\nWeekly limit\n20% used")
    tasks = [
        TaskCapsule(task_id=f"t{i}", project_id="p", instructions="x") for i in range(2)
    ]
    assignments = plan_balanced_fanout(pool, "p", tasks, use_git_worktrees=False)
    assert {a.account_id for a in assignments} == {"a", "b"}
    assert assignments[0].account_id == "a"


def test_ui_copy_and_tunnel_guides_updated() -> None:
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "version-badge" not in html and "isolation-badge" not in html
    assert "btn-copy-prompt" not in html and "btn-tunnel-save" not in html
    assert "管道 1（宿主-&gt;Gemini-&gt;生产环境）" in html
    assert "管道 2（Gemini-&gt;生产环境）" in html
    assert "Cloudflare 固定域名" in html
    assert "复制Hub令牌" in html
    assert "复制地址并连接Gemini Connector" in html
    assert "复制免认证地址并连接" in html
    assert "当前可使用账号：${usable}个" in js
    assert "add-env-id" not in html and "acct-id" not in html
    assert "btn-add-env" not in html
    assert "http://" not in html and "https://" not in html
    guides = get_tunnel_wizard_guides()
    assert "点击“启动”" in guides["cloudflare_quick"]["steps"][0]
    assert "软件重启后临时域名会变，需重新连接 MCP" in guides["cloudflare_quick"]["note"]
    named = guides["cloudflare_named"]
    assert named["note"] == "域名固定，适合长期连接。"
    assert any("one.dash.cloudflare.com" in link["url"] for link in named["links"])
    ngrok = guides["ngrok"]
    assert ngrok["title"] == "ngrok 静态域名"
    assert "免费用户并发端点上限3个" in ngrok["note"]
    assert any("dashboard.ngrok.com/domains" in link["url"] for link in ngrok["links"])


async def test_auto_generated_ids_and_overview_usable_count(tmp_path: Path) -> None:
    ws = tmp_path / "proj"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="proj", path=str(ws), is_primary=True)])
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
        env = await c.post(
            "/api/environments",
            json={"kind": "local", "label": "demo", "roots": [{"root_id": "main", "path": str(ws)}]},
        )
        assert env.status_code == 200 and env.json()["backend_id"]
        acc = await c.post("/api/accounts", json={"label": "Work"})
        assert acc.status_code == 200 and acc.json()["account_id"].startswith("account-")
        ov = (await c.get("/api/overview")).json()
        assert ov["pipelines"]["accounts_usable"] == 1
        assert ov["pipelines"]["host_to_gemini_active"] == 0
        assert "active_tasks" in ov
        listed = await c.get("/api/accounts")
        assert listed.status_code == 200 and listed.json()[0]["account_name"]
    await be.close()


async def test_dispatch_quota_exhausted_falls_back_to_host(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    disp = ToolDispatcher({"local": be}, task_store=TaskRuntimeStore(state_dir=tmp_path / "st"))
    disp.availability_checker = lambda: (False, "all Gemini accounts current usage is exhausted (100%)")
    out = await disp.call_tool("dispatch_autonomous_mission", {"instructions": "write the feature"})
    assert out["status"] == "quota_exhausted" and out["fallback_to_host"] is True
    assert "host" in out["message"].lower()
    assert disp.task_store.pending_count() == 0
    await be.close()


def test_rg_json_two_pass_fills_context_after(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import json as _json
    from types import SimpleNamespace

    from gembridge.core import searchcode

    events = [
        {"type": "context", "data": {"path": {"text": "app.py"}, "line_number": 1, "lines": {"text": "# before"}}},
        {"type": "match", "data": {"path": {"text": "app.py"}, "line_number": 2, "lines": {"text": "needle = 2"}}},
        {"type": "context", "data": {"path": {"text": "app.py"}, "line_number": 3, "lines": {"text": "# after"}}},
    ]
    stdout = ("\n".join(_json.dumps(e) for e in events) + "\n").encode("utf-8")

    def fake_run(*args, **kwargs):
        return SimpleNamespace(returncode=0, stdout=stdout, stderr=b"")

    monkeypatch.setattr(searchcode.subprocess, "run", fake_run)
    sr = searchcode._search_rg(
        "rg",
        tmp_path,
        "needle",
        regex=False,
        case_sensitive=True,
        max_matches=10,
        glob=None,
        context_lines=1,
        include_hidden=False,
        max_bytes=8192,
    )
    assert len(sr.matches) == 1
    m = sr.matches[0]
    assert m.context_before == ["# before"]
    assert m.context_after == ["# after"]


async def test_full_access_env_hidden_default_and_account_pause_roundtrip(tmp_path: Path) -> None:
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
        added = await c.post(
            "/api/environments",
            json={"kind": "local", "label": "整台电脑", "full_access": True, "roots": []},
        )
        assert added.status_code == 200
        envs = (await c.get("/api/environments")).json()
        defaults = [r for r in envs["registered"] if r["is_default"]]
        assert defaults and defaults[0]["roots"] == []
        created = next(r for r in envs["registered"] if r["backend_id"] == added.json()["backend_id"])
        assert created["full_access"] is True and created["category"] == "local"

        acc = await c.post("/api/accounts", json={"label": "Temp"})
        aid = acc.json()["account_id"]
        assert (await c.get("/api/overview")).json()["pipelines"]["accounts_usable"] == 1
        r1 = await c.post(f"/api/accounts/{aid}/pause", json={"paused": True})
        assert r1.status_code == 200 and r1.json()["paused"] is True
        assert (await c.get("/api/overview")).json()["pipelines"]["accounts_usable"] == 0
        r2 = await c.post(f"/api/accounts/{aid}/pause", json={"paused": False})
        assert r2.status_code == 200 and r2.json()["paused"] is False
        assert (await c.get("/api/overview")).json()["pipelines"]["accounts_usable"] == 1
    await be.close()


def test_prune_placeholder_accounts_keeps_logged_in_email(tmp_path: Path) -> None:
    from gembridge.browser.account_cleanup import prune_placeholder_accounts

    pool = MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage")
    pool.register_account(AccountSlotConfig(account_id="ghost", label="ghost", profile_dir=str(tmp_path / "ghost")))
    pool.register_account(
        AccountSlotConfig(account_id="real", label="a@b.c", email="a@b.c", profile_dir=str(tmp_path / "real"))
    )

    from types import SimpleNamespace

    ghost = AccountSlotConfig(account_id="ghost", label="ghost", profile_dir=str(tmp_path / "ghost"))
    real = AccountSlotConfig(account_id="real", label="a@b.c", email="a@b.c", profile_dir=str(tmp_path / "real"))

    class _Store:
        saved = False

        def save(self, cfg: Any) -> None:
            self.saved = True

    cfg = SimpleNamespace(accounts=[ghost, real], worker_keys={"ghost": "k1", "real": "k2"})
    hub = SimpleNamespace(auth=SimpleNamespace(worker_keys={"ghost": "k1", "real": "k2"}))
    store = _Store()
    removed = prune_placeholder_accounts(pool, cfg, hub, store)
    assert removed == ["ghost"] and "ghost" not in pool.slots and "real" in pool.slots
    assert store.saved is True


async def test_updater_detects_newer_github_release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from gembridge.core import updater as updater_mod
    from gembridge.core.updater import AppUpdater

    class _Resp:
        status_code = 200

        def json(self) -> dict:
            return {
                "tag_name": "v9.9.9",
                "html_url": "https://github.com/ShiningSugar35/GemBridgeStudio/releases/tag/v9.9.9",
                "body": "notes",
                "assets": [
                    {
                        "name": "GemBridgeStudio-Setup-9.9.9.exe",
                        "browser_download_url": "https://example.invalid/setup.exe",
                        "digest": "sha256:" + "a" * 64,
                    }
                ],
            }

    class _Client:
        def __init__(self, *args, **kwargs) -> None:
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args) -> None:
            return None

        async def get(self, *args, **kwargs) -> _Resp:
            return _Resp()

    monkeypatch.setattr(updater_mod.httpx, "AsyncClient", _Client)
    ap = AppUpdater(tmp_path, install_dir=tmp_path, current_version="0.2.0")
    status = await ap.check()
    assert status.state == "available"
    assert status.latest_version == "9.9.9"
    assert status.asset_name == "GemBridgeStudio-Setup-9.9.9.exe"


async def test_plugin_path_change_lifts_to_parent_and_rejects_bad_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GEMBRIDGE_PLUGIN_DIR", "")
    monkeypatch.setenv("GEMBRIDGE_BROWSER_DIR", "")
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, state_dir=tmp_path / "state")
    parent = tmp_path / "antigravity"
    old_dir = parent / "gembridge"
    old_dir.mkdir(parents=True)
    (old_dir / "plugin.json").write_text('{"name":"gembridge"}', encoding="utf-8")
    (old_dir / "rules").mkdir()
    (old_dir / "rules" / "AGENTS.md").write_text("rules", encoding="utf-8")
    cfg_store = ConfigStore(tmp_path / "state")
    cfg_store.save(AppConfig(plugin_dir=str(old_dir)))
    app = build_full_app(
        hub,
        config_store=cfg_store,
        antigravity_home=tmp_path / "ag",
        enable_scheduler=False,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as c:
        moved = await c.post("/api/config/paths/plugin", json={"path": str(parent)})
        assert moved.status_code == 200 and moved.json()["migrated"] is True
        assert (parent / "plugin.json").is_file()
        assert (parent / "rules" / "AGENTS.md").is_file()
        assert not old_dir.exists()
        assert cfg_store.load().plugin_dir == str(parent.resolve())

        sub = await c.post("/api/config/paths/plugin", json={"path": str(parent / "nested")})
        assert sub.status_code == 400 and "子目录" in sub.json()["detail"]

        other = tmp_path / "other"
        other.mkdir()
        (other / "taken.txt").write_text("x", encoding="utf-8")
        busy = await c.post("/api/config/paths/plugin", json={"path": str(other)})
        assert busy.status_code == 400 and "非空" in busy.json()["detail"]
    await be.close()


def test_ensure_plugin_junction_replaces_broken_junction(tmp_path: Path) -> None:
    import subprocess
    import sys

    from gembridge.integrations.antigravity import ensure_plugin_junction

    if sys.platform != "win32":
        return
    target = tmp_path / "new-plugin"
    target.mkdir()
    (target / "plugin.json").write_text("{}", encoding="utf-8")
    gone = tmp_path / "gone"
    gone.mkdir()
    link = tmp_path / "link"
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(gone)], check=True)
    gone.rmdir()
    assert link.is_junction() and not link.exists()
    try:
        ensure_plugin_junction(link, target)
        assert link.is_junction() and link.exists()
        assert (link / "plugin.json").is_file()
    finally:
        if link.is_junction():
            link.rmdir()
