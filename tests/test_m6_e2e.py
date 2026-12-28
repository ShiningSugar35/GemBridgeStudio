"""End-to-end verification tests for M6: Pipeline 1, Pipeline 2, and CLI smoke checks."""

from __future__ import annotations

import json
import stat
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx

from gembridge import cli
from gembridge.backends import LocalBackend, SSHBackend
from gembridge.browser import CDPClient, MultiAccountWorkerPool, RalphLoopSupervisor
from gembridge.core import (
    RECEIPT_MAX_BYTES,
    AccountSlotConfig,
    SSHOptions,
    WorkspaceRoot,
    sha256_bytes,
)
from gembridge.gateway import CapabilityAuth, GemBridgeHub
from gembridge.integrations import StdioHubBridge
from gembridge.ui import ConfigStore, build_full_app


class _E2ESFTPFile:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self._path = path

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args: object) -> None:
        return

    async def read(self) -> bytes:
        return self._store[self._path]

    async def write(self, data: bytes) -> None:
        self._store[self._path] = data


class _E2ESFTP:
    def __init__(self, store: dict[str, bytes]) -> None:
        self.store = store

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args: object) -> None:
        return

    def open(self, path: str, mode: str) -> _E2ESFTPFile:
        return _E2ESFTPFile(self.store, path)

    async def exists(self, path: str) -> bool:
        return path in self.store

    async def makedirs(self, path: str, exist_ok: bool = True) -> None:
        return

    async def posix_rename(self, src: str, dst: str) -> None:
        self.store[dst] = self.store.pop(src)

    async def remove(self, path: str) -> None:
        self.store.pop(path, None)

    async def scandir(self, path: str) -> list[SimpleNamespace]:
        prefix = path.rstrip("/") + "/"
        out = []
        for full, data in self.store.items():
            if full.startswith(prefix) and "/" not in full[len(prefix) :]:
                out.append(
                    SimpleNamespace(
                        filename=full[len(prefix) :],
                        attrs=SimpleNamespace(permissions=stat.S_IFREG | 0o644, size=len(data)),
                    )
                )
        return out


class _E2ESSHConn:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {"/srv/cloud/config.yaml": b"env: staging\n"}

    def is_closed(self) -> bool:
        return False

    def start_sftp_client(self) -> _E2ESFTP:
        return _E2ESFTP(self.files)

    async def run(self, cmd: str, check: bool = False) -> SimpleNamespace:
        return SimpleNamespace(exit_status=0, stdout="ssh-check-ok\n", stderr="")

    def close(self) -> None:
        return

    async def wait_closed(self) -> None:
        return


def _rpc(method: str, params: dict[str, Any] | None = None, req_id: int = 1) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}


def _make_worker_cdp() -> tuple[CDPClient, list[str]]:
    triggers: list[str] = []

    async def handler(method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        if method == "Target.createTarget":
            return {"targetId": "tab-e2e-1"}
        if method == "Runtime.evaluate":
            expr = str((params or {}).get("expression") or "")
            if "data-model-option" in expr and "models" in expr:
                return {
                    "result": {
                        "value": {
                            "models": [
                                {"label": "Gemini Flash", "thinking_tiers": ["Low", "High"]},
                                {"label": "Gemini Pro", "thinking_tiers": ["Low", "Medium", "High", "XHigh"]},
                            ]
                        }
                    }
                }
            if "rich-textarea" in expr:
                triggers.append(expr)
                return {"result": {"value": True}}
            if "data-generating" in expr or "accounts.google.com" in expr:
                return {"result": {"value": False}}
            if "gembridgeAutoAllowInstalled" in expr:
                return {"result": {"value": "installed"}}
            return {"result": {"value": True}}
        return {}

    return CDPClient("ws://127.0.0.1:9455/devtools/browser", command_handler=handler), triggers


async def test_pipeline1_end_to_end_stdio_to_cdp_to_receipt_and_rollback(tmp_path: Path) -> None:
    ws = tmp_path / "repo"
    ws.mkdir()
    orig_bytes = b"VALUE = 10\n"
    (ws / "calc.py").write_bytes(orig_bytes)

    local_be = LocalBackend([WorkspaceRoot(root_id="repo", path=str(ws), is_primary=True)])
    auth = CapabilityAuth(hub_key="e2e-hub-key", worker_keys={"acct1": "e2e-worker-key"})
    hub = GemBridgeHub({"local": local_be}, auth=auth, state_dir=tmp_path / "state")
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "state"),
        antigravity_home=tmp_path / "ag",
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage"),
    )
    transport = httpx.ASGITransport(app=app)

    # 1. Host agent delegates task via stdio_bridge
    stdio = StdioHubBridge("http://127.0.0.1:18765", hub_key="e2e-hub-key", transport=transport)
    delegated = await stdio.handle_tool_call(
        "delegate_to_gemini",
        {
            "title": "Bump VALUE",
            "instructions": "Set VALUE = 42 in calc.py and verify with Python.",
            "task_weight": "deep",
        },
    )
    task_id = delegated["task_id"]

    # 2. Worker pool selects Auto highest reasoning tier and injects compact trigger via CDP
    cdp, triggers = _make_worker_cdp()

    async def _factory(slot) -> CDPClient:
        return cdp

    pool = MultiAccountWorkerPool(
        cdp_factory=_factory, base_cdp_port=9455, storage_root=tmp_path / "browser_storage"
    )
    pool.register_account(AccountSlotConfig(account_id="acct1", profile_dir=str(tmp_path / "p1")))
    capsule = hub.task_store.get_task(task_id)
    assert capsule is not None
    dispatch = await pool.dispatch_task("acct1", capsule)
    assert dispatch["status"] == "dispatched"
    assert dispatch["model"] is None
    assert dispatch["execution_mode"] == "chat"
    assert len(dispatch["trigger"]) <= 80
    assert triggers

    # 3. Gemini worker invokes MCP endpoints over worker route: claim -> apply_changeset -> report_task_done
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:18765") as client:
        claim = await client.post(
            "/mcp/worker-acct1/e2e-worker-key",
            json=_rpc("tools/call", {"name": "get_pending_task", "arguments": {}}),
        )
        claimed = claim.json()["result"]["structuredContent"]
        assert claimed["has_task"] is True
        assert claimed["task"]["task_id"] == task_id

        cs_resp = await client.post(
            "/mcp/worker-acct1/e2e-worker-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "apply_changeset",
                    "arguments": {
                        "task_id": task_id,
                        "note": "set VALUE=42",
                        "operations": [
                            {
                                "op": "patch",
                                "path": "calc.py",
                                "patch": "<<<<<<< SEARCH\nVALUE = 10\n=======\nVALUE = 42\n>>>>>>> REPLACE\n",
                                "expected_sha256": sha256_bytes(orig_bytes),
                            }
                        ],
                        "verify_command": f'"{sys.executable}" -c "import calc; assert calc.VALUE == 42"',
                    },
                },
            ),
        )
        cs_sc = cs_resp.json()["result"]["structuredContent"]
        assert cs_sc["verify"]["exit_code"] == 0
        snap_id = cs_sc["snapshot_id"]

        done_resp = await client.post(
            "/mcp/worker-acct1/e2e-worker-key",
            json=_rpc(
                "tools/call",
                {"name": "report_task_done", "arguments": {"task_id": task_id, "summary": "Updated VALUE to 42"}},
            ),
        )
        receipt = done_resp.json()["result"]["structuredContent"]
        assert receipt["status"] == "completed"
        encoded_receipt = json.dumps(receipt, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
        assert len(encoded_receipt) <= RECEIPT_MAX_BYTES

    # 4. Host agent checks receipt via stdio_bridge and tests 1-click CAS rollback
    status_out = await stdio.handle_tool_call("check_worker_status", {"task_id": task_id})
    assert status_out["status"] == "completed"
    assert status_out["receipt"]["files_changed"][0]["path"] == "calc.py"

    await stdio.handle_tool_call("rollback_worker_changes", {"snapshot_id": snap_id})
    assert (ws / "calc.py").read_bytes() == orig_bytes
    await local_be.close()


async def test_pipeline2_multi_root_ssh_mission_and_ralph_loop(tmp_path: Path) -> None:
    root_a = tmp_path / "frontend"
    root_b = tmp_path / "backend"
    root_a.mkdir()
    root_b.mkdir()
    (root_a / "index.html").write_bytes(b"<h1>Hi</h1>\n")
    (root_b / "api.py").write_bytes(b"OK = True\n")

    local_be = LocalBackend(
        [
            WorkspaceRoot(root_id="fe", path=str(root_a), is_primary=True),
            WorkspaceRoot(root_id="be", path=str(root_b)),
        ]
    )
    ssh_conn = _E2ESSHConn()

    async def _connect(_opts: SSHOptions) -> _E2ESSHConn:
        return ssh_conn

    ssh_be = SSHBackend(SSHOptions(host="10.0.0.8", username="ops"), "/srv/cloud", connector=_connect)

    auth = CapabilityAuth(hub_key="p2-key")
    hub = GemBridgeHub({"local": local_be, "cloud": ssh_be}, auth=auth, state_dir=tmp_path / "p2_state")
    app = build_full_app(
        hub,
        config_store=ConfigStore(tmp_path / "p2_state"),
        antigravity_home=tmp_path / "ag2",
        worker_pool=MultiAccountWorkerPool(storage_root=tmp_path / "browser_storage2"),
    )
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="https://demo.trycloudflare.com") as client:
        # List multi-root local + remote SSH backends
        ws_list = await client.post(
            "/mcp/hub/p2-key",
            json=_rpc("tools/call", {"name": "list_workspaces", "arguments": {}}),
        )
        bids = {w["backend_id"] for w in ws_list.json()["result"]["structuredContent"]["workspaces"]}
        assert bids == {"local", "cloud"}

        # Read from remote SSH backend
        r_ssh = await client.post(
            "/mcp/hub/p2-key",
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"backend_id": "cloud", "path": "config.yaml"}}),
        )
        assert "env: staging" in r_ssh.json()["result"]["structuredContent"]["content"]

        # Read from aliased second local root
        r_be = await client.post(
            "/mcp/hub/p2-key",
            json=_rpc("tools/call", {"name": "read_file", "arguments": {"backend_id": "local", "path": "be:api.py"}}),
        )
        assert "OK = True" in r_be.json()["result"]["structuredContent"]["content"]

        # Dispatch autonomous mission targeting SSH backend -> drive Ralph-Loop to completion
        dm = await client.post(
            "/mcp/hub/p2-key",
            json=_rpc(
                "tools/call",
                {
                    "name": "dispatch_autonomous_mission",
                    "arguments": {
                        "backend_id": "cloud",
                        "title": "Switch env to prod",
                        "instructions": "Update config.yaml to env: prod and call report_task_done.",
                    },
                },
            ),
        )
        m_data = dm.json()["result"]["structuredContent"]
        mission_id = m_data["mission_id"]
        task_id = m_data["task_id"]

        cdp, _ = _make_worker_cdp()
        sup = RalphLoopSupervisor(hub.task_store)
        step1 = await sup.step_mission(mission_id, cdp)
        assert step1.status == "running" and step1.turn == 1

        # Complete via report_task_done -> Ralph-Loop sees completion receipt
        hub.task_store.complete_task(task_id, status="completed", summary="Switched to prod")
        step2 = await sup.step_mission(mission_id, cdp)
        assert step2.status == "completed"

    await local_be.close()
    await ssh_be.close()


def test_cli_doctor_smoke(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setattr(cli, "_default_state_dir", lambda: tmp_path / "state")
    rc = cli.main(["doctor", "--workspace", str(tmp_path)])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Python 运行环境" in captured.out
    assert "CAS 增量备份容量" in captured.out
    assert "Antigravity 插件集成" in captured.out
