"""Regression tests for unified desktop/tray wake, attached tray, Windows atomic replace, and connector UX."""

from __future__ import annotations

import os
import sys
import time
import types
from pathlib import Path
from typing import Any, Self

import pytest
from fastapi.testclient import TestClient

from gembridge import cli, desktop, runtime
from gembridge.backends import LocalBackend
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.browser.usage import UsageSnapshot
from gembridge.browser.usage_ops import refresh_usage
from gembridge.core.models import AccountSlotConfig, AppConfig, WorkspaceRoot
from gembridge.gateway import BackgroundMissionScheduler, CapabilityAuth, GemBridgeHub
from gembridge.gateway.tools import TaskRuntimeStore
from gembridge.ui import ConfigStore, build_full_app


def test_replace_file_with_retry_survives_transient_permission_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "src.tmp"
    dst = tmp_path / "dst.json"
    src.write_text('{"ok": true}\n', encoding="utf-8")
    dst.write_text('{"ok": false}\n', encoding="utf-8")

    real_replace = os.replace
    attempts = {"n": 0}

    def _flaky_replace(s: Any, d: Any) -> None:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise PermissionError("simulated WinError 5 sharing violation")
        real_replace(s, d)

    monkeypatch.setattr(os, "replace", _flaky_replace)
    runtime.replace_file_with_retry(src, dst, attempts=5, base_delay_s=0.001)
    assert attempts["n"] == 3
    assert '"ok": true' in dst.read_text(encoding="utf-8")


def test_load_persisted_missions_writes_recovered_task_only_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sdir = tmp_path / "state"
    store1 = TaskRuntimeStore(state_dir=sdir)
    rec = store1.create_mission(instructions="resume cleanly", backend_id="local")
    store1.mark_dispatched(rec.task_id, account_id="acct-1", status="running")

    writes: list[str] = []
    from gembridge.gateway import tools as tools_mod

    orig_write = tools_mod._atomic_json_write

    def _spy_write(path: Path, payload: Any) -> None:
        writes.append(path.name)
        orig_write(path, payload)

    monkeypatch.setattr(tools_mod, "_atomic_json_write", _spy_write)
    store2 = TaskRuntimeStore(state_dir=sdir)
    cap = store2.get_task(rec.task_id)
    assert cap is not None and cap.status == "pending"
    assert writes.count(f"task_{rec.task_id}.json") == 1


def test_wake_prefers_minimized_desktop_shell_when_webview_available(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sdir = tmp_path / "state"
    sdir.mkdir()
    ConfigStore(sdir).save(AppConfig(listen_port=18991, listen_port_locked=True))
    monkeypatch.setattr(cli, "_default_state_dir", lambda: sdir)
    monkeypatch.setattr(runtime, "find_running_instance", lambda *a, **k: None)
    monkeypatch.setattr(runtime, "can_use_desktop_shell", lambda: True)

    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        runtime,
        "spawn_detached",
        lambda argv, *, log_path, cwd=None: captured.update(argv=argv, log_path=log_path),
    )

    assert cli.main(["wake", "--silent"]) == 0
    argv = captured["argv"]
    assert "gembridge.desktop" in argv
    assert "--minimized" in argv
    assert "--no-tray" not in argv


def test_attached_webview_creates_tray_and_hides_on_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events_log: list[str] = []

    class _Events:
        def __init__(self) -> None:
            self.handlers: list[Any] = []

        def __iadd__(self, fn: Any) -> Self:
            self.handlers.append(fn)
            return self

    class _FakeWin:
        def __init__(self) -> None:
            self.closing = _Events()
            self.events = types.SimpleNamespace(closing=self.closing)
            self.hidden = False
            self.destroyed = False

        def hide(self) -> None:
            self.hidden = True
            events_log.append("win.hide")

        def show(self) -> None:
            self.hidden = False

        def restore(self) -> None:
            return None

        def destroy(self) -> None:
            self.destroyed = True
            events_log.append("win.destroy")

    created_windows: list[_FakeWin] = []

    def _create_window(*_a: Any, **kw: Any) -> _FakeWin:
        assert kw.get("hidden") is False
        w = _FakeWin()
        created_windows.append(w)
        return w

    def _start(**_kw: Any) -> None:
        # Simulate user clicking the window X close button while tray is active:
        w = created_windows[0]
        should_close = w.events.closing.handlers[0]()
        assert should_close is False
        assert w.hidden is True
        assert w.destroyed is False

    fake_webview = types.SimpleNamespace(create_window=_create_window, start=_start)
    monkeypatch.setitem(sys.modules, "webview", fake_webview)
    monkeypatch.setattr(desktop.sys, "platform", "win32")

    tray_started: list[bool] = []

    class _FakeTray:
        def __init__(self, actions: Any) -> None:
            self.actions = actions

        def is_supported(self) -> bool:
            return True

        def run_blocking(self) -> bool:
            tray_started.append(True)
            return True

        def stop(self) -> None:
            events_log.append("tray.stop")

    monkeypatch.setattr(desktop, "GemBridgeTray", _FakeTray)
    monkeypatch.setattr(desktop.httpx, "Client", lambda *a, **k: (_ for _ in ()).throw(OSError("offline")))

    rc = desktop._run_webview_only(
        "http://127.0.0.1:18765/",
        use_tray=True,
        minimized=False,
        state_dir=tmp_path,
    )
    assert rc == 0
    assert "win.hide" in events_log


async def test_consecutive_unclaimed_handshakes_isolate_account_and_per_account_connect_resets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    be = LocalBackend([WorkspaceRoot(root_id="main", path=str(ws), is_primary=True)])
    hub = GemBridgeHub({"local": be}, auth=CapabilityAuth(hub_key="ux-k"), state_dir=tmp_path / "st")
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    s2 = pool.register_account(AccountSlotConfig(account_id="account-2", email="a2@example.com"))
    s3 = pool.register_account(AccountSlotConfig(account_id="account-3", email="a3@example.com"))

    sched = BackgroundMissionScheduler(hub, pool, hard_handshake_timeout_s=90.0)
    t0 = time.monotonic()

    # Two consecutive unclaimed handshakes on account-3 must auto-isolate account-3 with a clear reason.
    for _ in range(2):
        rec = hub.task_store.create_mission(instructions="check", backend_id="local")
        sched._dispatched_tasks.add(rec.task_id)
        sched._task_dispatched_at[rec.task_id] = t0
        hub.task_store.mark_dispatched(rec.task_id, account_id="account-3", status="dispatched")
        await sched.supervise_missions(now=t0 + 95.0)

    assert s3.consecutive_unclaimed_handshakes == 2
    assert s3.needs_human is True
    assert "连接器" in (s3.needs_human_reason or "")
    assert s2.needs_human is False

    # Usage refresh seeing signed-in email must NOT mask a broken MCP connector.
    class _SignedInCDP:
        async def ensure_page_session(self) -> str:
            return "s1"

        async def wait_for_page_ready(self, *, session_id: str | None = None, timeout_s: float = 8.0) -> None:
            _ = (session_id, timeout_s)

        async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
            _ = session_id
            return "a3@example.com"

        async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
            _ = session_id
            return {"ok": True, "text": "Current usage\n1% used Resets at 2:35 AM\nWeekly limit\n6% used Resets Jan 4"}

    s3.cdp_client = _SignedInCDP()  # type: ignore[assignment]
    s3.hibernated = False
    s3.usage = UsageSnapshot(ok=True, current_usage="1% used", weekly_limit="6% used", fetched_at=1.0)
    snap = await refresh_usage(pool, "account-3", wake_if_hibernated=False)
    assert snap.ok is True
    assert s3.needs_human is True

    # Clicking per-account "连接器授权" opens specifically account-3 and clears the isolation flag.
    opened_for: list[str | None] = []

    async def _fake_open(_pool: Any, _url: str, *, fill_text: str | None = None, account_id: str | None = None) -> dict[str, Any]:
        _ = fill_text
        opened_for.append(account_id)
        return {"opened": "managed_profile", "filled": True, "account_id": account_id}

    monkeypatch.setattr("gembridge.browser.gemini_link.open_gemini_page", _fake_open)
    store = ConfigStore(tmp_path / "st")
    store.save(AppConfig(hub_key="ux-k"))
    app = build_full_app(hub, config_store=store, worker_pool=pool, enable_scheduler=False)
    with TestClient(app, base_url="http://127.0.0.1:18765", client=("127.0.0.1", 50000)) as tc:
        accts_before = {a["account_id"]: a for a in tc.get("/api/accounts").json()}
        assert accts_before["account-3"]["needs_human"] is True
        assert "连接器" in (accts_before["account-3"]["needs_human_reason"] or "")

        r_conn = tc.post("/api/connect/gemini", json={"target": "connector", "account_id": "account-3"})
        assert r_conn.status_code == 200
        assert opened_for == ["account-3"]
        assert s3.needs_human is False
        assert s3.consecutive_unclaimed_handshakes == 0

        r_vis = tc.post("/api/accounts/visibility", json={"visible": True})
        assert r_vis.status_code == 200 and r_vis.json()["visible"] is True
        assert tc.get("/api/overview").json()["background_visible"] is True
    await be.close()
