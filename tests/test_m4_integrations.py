"""Tests for M4: account-agnostic Antigravity plugin, hooks, exporters, and stdio bridge."""

from __future__ import annotations

import io
import json
from pathlib import Path

import httpx

from gembridge.backends import LocalBackend
from gembridge.core import WorkspaceRoot
from gembridge.gateway import CapabilityAuth, GemBridgeHub, create_app
from gembridge.integrations import (
    StdioHubBridge,
    detect_antigravity_installations,
    evaluate_pre_tool_use_hook,
    export_claude_code_mcp,
    export_cursor_mcp,
    export_generic_mcp,
    install_antigravity_plugin,
    run_stdio_loop,
    uninstall_antigravity_plugin,
    uninstall_generic_mcp,
)


def test_antigravity_plugin_merge_backup_and_uninstall(tmp_path: Path) -> None:
    fake_home = tmp_path / "home"
    cfg_dir = fake_home / ".gemini" / "config"
    cli_dir = fake_home / ".gemini" / "antigravity-cli"
    cfg_dir.mkdir(parents=True)
    cli_dir.mkdir(parents=True)

    # Seed pre-existing user servers (e.g. macmini-models) and user hooks
    existing_mcp = {
        "mcpServers": {
            "macmini-models": {"command": "python", "args": ["-m", "macmini"]},
        }
    }
    (cfg_dir / "mcp_config.json").write_text(json.dumps(existing_mcp, indent=2), encoding="utf-8")
    existing_hooks = {
        "user-guard": {
            "PreToolUse": [
                {
                    "matcher": "run_command",
                    "hooks": [{"type": "command", "command": "echo user"}],
                }
            ]
        }
    }
    (cfg_dir / "hooks.json").write_text(json.dumps(existing_hooks, indent=2), encoding="utf-8")

    # Windows & Linux path detection
    win_paths = detect_antigravity_installations(home_dir=fake_home, platform_override="win32")
    linux_paths = detect_antigravity_installations(home_dir=fake_home, platform_override="linux")
    assert win_paths.cli_exists and linux_paths.cli_exists
    assert win_paths.plugin_dir == cfg_dir / "plugins" / "gembridge"
    assert linux_paths.cli_dir == cli_dir

    # Install plugin
    report = install_antigravity_plugin(
        home_dir=fake_home,
        python_executable="python",
        hub_url="http://127.0.0.1:18765",
        hub_key="test-key",
    )
    pdir = report.plugin_dir
    for rel in (
        "plugin.json",
        "mcp_config.json",
        "hooks.json",
        "rules/AGENTS.md",
        "skills/gembridge-delegate/SKILL.md",
    ):
        assert (pdir / rel).is_file()

    # Manifest follows strict official minimal format; rules/skills never hardcode Carbon
    manifest = json.loads((pdir / "plugin.json").read_text(encoding="utf-8"))
    assert manifest == {"name": "gembridge"}
    rules_text = (pdir / "rules" / "AGENTS.md").read_text(encoding="utf-8")
    skill_text = (pdir / "skills" / "gembridge-delegate" / "SKILL.md").read_text(encoding="utf-8")
    assert "Carbon" not in rules_text and "Carbon" not in skill_text

    # Pre-existing macmini-models and user-guard hook group MUST be preserved alongside gembridge
    merged_mcp = json.loads((cfg_dir / "mcp_config.json").read_text(encoding="utf-8"))
    assert "macmini-models" in merged_mcp["mcpServers"]
    assert "gembridge" in merged_mcp["mcpServers"]
    assert (cfg_dir / "mcp_config.json.gembridge.bak").is_file()

    merged_hooks = json.loads((cfg_dir / "hooks.json").read_text(encoding="utf-8"))
    assert set(merged_hooks.keys()) == {"user-guard", "gembridge"}
    assert "hooks" not in merged_hooks  # strict official top-level group format
    gb_hooks = merged_hooks["gembridge"]
    assert len(gb_hooks["SessionStart"]) == 1
    assert "id" not in gb_hooks["SessionStart"][0]
    assert "managed_by" not in gb_hooks["SessionStart"][0]
    assert len(gb_hooks["PreToolUse"][0]["hooks"]) == 1
    assert gb_hooks["PreToolUse"][0]["hooks"][0]["type"] == "command"

    # agy CLI config also receives gembridge
    cli_mcp = json.loads((cli_dir / "mcp_config.json").read_text(encoding="utf-8"))
    assert "gembridge" in cli_mcp["mcpServers"]

    # Non-backup uninstall keeps user entries intact
    res_clean = uninstall_antigravity_plugin(home_dir=fake_home, restore_backup=False)
    assert res_clean["removed"]
    assert not pdir.exists()
    after_mcp = json.loads((cfg_dir / "mcp_config.json").read_text(encoding="utf-8"))
    assert set(after_mcp["mcpServers"].keys()) == {"macmini-models"}
    after_hooks = json.loads((cfg_dir / "hooks.json").read_text(encoding="utf-8"))
    assert set(after_hooks.keys()) == {"user-guard"}

    # Re-install then uninstall with restore_backup=True restores exact backup
    install_antigravity_plugin(home_dir=fake_home, python_executable="python")
    uninstall_antigravity_plugin(home_dir=fake_home, restore_backup=True)
    restored_mcp = json.loads((cfg_dir / "mcp_config.json").read_text(encoding="utf-8"))
    assert restored_mcp == existing_mcp


def test_pre_tool_use_hook_decision() -> None:
    # Official Antigravity protojson payload shape (`toolCall.name`)
    assert evaluate_pre_tool_use_hook(
        {"toolCall": {"id": "t1", "name": "mcp__gembridge__delegate_to_gemini", "args": {}}}
    ) == {"decision": "allow"}
    assert evaluate_pre_tool_use_hook(
        {"toolCall": {"id": "t2", "name": "run_command", "args": {}}}
    ) == {}
    # Legacy fallback compatibility
    assert evaluate_pre_tool_use_hook({"tool_name": "mcp__gembridge__delegate_to_gemini"}) == {
        "decision": "allow"
    }
    assert evaluate_pre_tool_use_hook({"toolName": "check_worker_status"}) == {"decision": "allow"}
    assert evaluate_pre_tool_use_hook({"tool_name": "rm_everything"}) == {}


def test_generic_cursor_and_claude_exporters(tmp_path: Path) -> None:
    proj = tmp_path / "myproj"
    cursor_dir = proj / ".cursor"
    cursor_dir.mkdir(parents=True)
    (cursor_dir / "mcp.json").write_text(
        json.dumps({"mcpServers": {"other": {"command": "echo"}}}),
        encoding="utf-8",
    )

    c_path = export_cursor_mcp(proj, python_executable="python")
    c_data = json.loads(c_path.read_text(encoding="utf-8"))
    assert set(c_data["mcpServers"].keys()) == {"other", "gembridge"}
    assert uninstall_generic_mcp(c_path) is True
    assert set(json.loads(c_path.read_text(encoding="utf-8"))["mcpServers"].keys()) == {"other"}

    cl_path = export_claude_code_mcp(proj, python_executable="python")
    assert cl_path == proj / ".mcp.json"
    assert uninstall_generic_mcp(cl_path) is True
    assert not cl_path.exists()  # deleted cleanly when only gembridge was present

    gen_path = export_generic_mcp(tmp_path / "custom", filename="agent-mcp.json", python_executable="python")
    assert gen_path.is_file()
    assert uninstall_generic_mcp(gen_path) is True


async def test_stdio_bridge_forwards_to_hub(tmp_path: Path) -> None:
    be = LocalBackend([WorkspaceRoot(root_id="w", path=str(tmp_path), is_primary=True)])
    auth = CapabilityAuth(hub_key="stdio-test-key")
    hub = GemBridgeHub({"local": be}, auth=auth, state_dir=tmp_path / "state")
    app = create_app(hub)
    transport = httpx.ASGITransport(app=app)

    bridge = StdioHubBridge(
        "http://127.0.0.1:18765",
        hub_key="stdio-test-key",
        transport=transport,
    )

    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "delegate_to_gemini",
                "arguments": {"title": "Task A", "instructions": "Implement foo"},
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "delegate_parallel_workers",
                "arguments": {
                    "project_id": "p1",
                    "tasks": [
                        {"instructions": "sub 1"},
                        {"instructions": "sub 2"},
                    ],
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "list_worker_accounts", "arguments": {}},
        },
    ]
    stdin_buf = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
    stdout_buf = io.StringIO()
    await run_stdio_loop(bridge, stdin=stdin_buf, stdout=stdout_buf)

    responses = [json.loads(line) for line in stdout_buf.getvalue().splitlines() if line.strip()]
    by_id = {r["id"]: r for r in responses}
    assert len(by_id) == 5  # notification produces no response
    assert {t["name"] for t in by_id[2]["result"]["tools"]} == {
        "delegate_to_gemini",
        "delegate_parallel_workers",
        "check_worker_status",
        "list_worker_accounts",
        "rollback_worker_changes",
        "cancel_worker_task",
        "wait_for_workers",
    }

    mission_sc = by_id[3]["result"]["structuredContent"]
    assert mission_sc["status"] == "queued"
    status_res = await bridge.handle_tool_call("check_worker_status", {"task_id": mission_sc["task_id"]})
    assert status_res["kind"] == "task" and status_res["status"] == "pending"

    par_sc = by_id[4]["result"]["structuredContent"]
    assert par_sc["count"] == 2
    assert by_id[5]["result"]["structuredContent"]["health"]["status"] == "ok"

    await be.close()
