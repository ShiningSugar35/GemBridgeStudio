from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from gembridge import cli as cli_mod
from gembridge import entrypoint, paths
from gembridge.core.updater import AppUpdater


def test_entrypoint_routes_dash_m_module_with_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[list[str]] = []

    def fake_run_module(mod: str, run_name: str | None = None, alter_sys: bool = False):
        seen.append([mod, str(run_name), str(alter_sys), *sys.argv[1:]])

    monkeypatch.setattr(entrypoint.runpy, "run_module", fake_run_module)
    rc = entrypoint.main(["-m", "fake_test_pkg.fake_mod", "status", "--port", "8786"])
    assert rc == 0
    assert seen == [["fake_test_pkg.fake_mod", "__main__", "True", "status", "--port", "8786"]]
    assert sys.argv[0]


def test_entrypoint_catches_module_system_exit_and_dispatches_cli_and_hook(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def raise_exit(mod: str, run_name: str | None = None, alter_sys: bool = False):
        raise SystemExit(3)

    monkeypatch.setattr(entrypoint.runpy, "run_module", raise_exit)
    assert entrypoint.main(["-m", "fake_test_pkg.other_mod", "x"]) == 3

    called: list[list[str]] = []
    monkeypatch.setattr(cli_mod, "main", lambda argv: called.append(list(argv)) or 0)
    assert entrypoint.main(["serve", "--port", "18799"]) == 0
    assert called == [["serve", "--port", "18799"]]

    monkeypatch.setattr(entrypoint.runpy, "run_module", lambda mod, run_name=None, alter_sys=False: called.append(["hook", mod]))
    assert entrypoint.main(["--hook-pre-tool"]) == 0
    assert called[-1] == ["hook", "gembridge.integrations.antigravity"]


def test_project_root_handles_frozen_and_source(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    fake_exe = tmp_path / "install_dir" / "GemBridge.exe"
    monkeypatch.setattr(sys, "executable", str(fake_exe))
    assert paths.project_root() == fake_exe.parent

    monkeypatch.delattr(sys, "frozen", raising=False)
    assert (paths.project_root() / "src" / "gembridge").is_dir()


def test_updater_helper_handles_non_ascii_install_path(tmp_path: Path, monkeypatch) -> None:
    install_dir = tmp_path / "中文目录 软件"
    install_dir.mkdir()
    (install_dir / "GemBridge.exe").write_bytes(b"MZ")
    installer = tmp_path / "下载" / "Setup-中文.exe"
    installer.parent.mkdir()
    installer.write_bytes(b"MZ")

    captured: list[list[str]] = []

    class _FakeProc:
        pass

    def fake_popen(argv, **kwargs):
        captured.append(list(argv))
        return _FakeProc()

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    upd = AppUpdater(tmp_path / "state", install_dir=install_dir, current_version="0.3.2")
    upd._launch_helper(installer)

    assert len(captured) == 1
    argv = captured[0]
    assert argv[0] == "powershell.exe" and "-File" in argv
    helper = Path(argv[argv.index("-File") + 1])
    assert helper.suffix == ".ps1" and helper.is_file()
    raw = helper.read_bytes()
    assert raw.startswith(b"\xef\xbb\xbf")
    content = raw.decode("utf-8-sig")
    assert str(install_dir) in content and "/CLOSEAPPLICATIONS" in content
    assert "('/DIR=' + $installDir)" in content


def test_standalone_spec_and_static_drag_region_wired() -> None:
    root = Path(__file__).resolve().parents[1]
    spec = (root / "scripts" / "gembridge.spec").read_text(encoding="utf-8")
    assert 'name="GemBridge"' in spec and "console=False" in spec and "upx=False" in spec
    assert 'gembridge/ui/static' in spec

    iss = (root / "scripts" / "GemBridgeStudio.iss").read_text(encoding="utf-8-sig")
    assert "UsePreviousAppDir=no" in iss and "CloseApplications=yes" in iss
    assert "fix_venv_home" not in iss and ".venv" not in iss

    html = (root / "src" / "gembridge" / "ui" / "static" / "index.html").read_text(encoding="utf-8")
    assert 'class="title-brand pywebview-drag-region"' in html
    assert 'class="title-drag pywebview-drag-region" id="title-drag"' in html
    assert "http://" not in html and "https://" not in html

    js = (root / "src" / "gembridge" / "ui" / "static" / "app.js").read_text(encoding="utf-8")
    assert ".pywebview-drag-region" in js and "follow_current" not in js


def test_source_is_python310_grammar_and_api_compatible() -> None:
    root = Path(__file__).resolve().parents[1]
    pyproject_text = (root / "pyproject.toml").read_text(encoding="utf-8")
    assert 'requires-python = ">=3.10"' in pyproject_text
    assert 'target-version = "py310"' in pyproject_text

    for py in sorted((root / "src").rglob("*.py")):
        src = py.read_text(encoding="utf-8")
        # Parse with Python 3.10 grammar so future edits cannot sneak in 3.11/3.12-only syntax.
        ast.parse(src, filename=str(py), feature_version=(3, 10))
        assert "datetime import UTC" not in src and "datetime.UTC" not in src

    from gembridge.core.models import utc_now_iso

    assert utc_now_iso().endswith("+00:00")


def test_window_drag_uses_nonblocking_post_message() -> None:
    root = Path(__file__).resolve().parents[1]
    desktop_src = (root / "src" / "gembridge" / "desktop.py").read_text(encoding="utf-8")
    block = desktop_src.split("def window_drag(self)", 1)[1].split("def window_begin_resize", 1)[0]
    assert "PostMessageW" in block and "GetCursorPos" in block and "SendMessageW" not in block
