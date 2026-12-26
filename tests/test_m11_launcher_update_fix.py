from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

from gembridge.core.updater import AppUpdater


def _load_fix_venv_module():
    script = Path(__file__).resolve().parents[1] / "scripts" / "fix_venv_home.py"
    spec = importlib.util.spec_from_file_location("fix_venv_home", script)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_ensure_venv_home_rewrites_stale_build_machine_home(tmp_path: Path) -> None:
    mod = _load_fix_venv_module()
    venv = tmp_path / ".venv"
    (venv / "Scripts").mkdir(parents=True)
    (venv / "pyvenv.cfg").write_text(
        "home = D:\\old_build_machine\\Python312\nversion_info = 3.12.10\n",
        encoding="utf-8",
    )
    fake_py = tmp_path / "target_python" / "python.exe"
    checked_venv: list[Path] = []

    def works(py: Path) -> bool:
        return py == fake_py

    def check_env(vp: Path) -> bool:
        checked_venv.append(vp)
        return True

    ok, chosen = mod.ensure_venv_home(
        venv, candidates=[Path("D:\\missing_python\\python.exe"), fake_py], works=works, check_env=check_env
    )
    assert ok is True and chosen == fake_py
    text = (venv / "pyvenv.cfg").read_text(encoding="utf-8")
    assert f"home = {fake_py.parent.resolve()}" in text
    assert "D:\\old_build_machine\\Python312" not in text
    assert "version_info = 3.12.10" in text
    assert checked_venv == [venv / "Scripts" / "python.exe"]


def test_ensure_venv_home_fails_cleanly_when_no_python312(tmp_path: Path) -> None:
    mod = _load_fix_venv_module()
    venv = tmp_path / ".venv"
    venv.mkdir()
    ok, chosen = mod.ensure_venv_home(
        venv,
        candidates=[Path("C:\\none\\python.exe")],
        works=lambda _: False,
        check_env=lambda _: True,
    )
    assert ok is False and chosen is None


def test_ensure_venv_home_works_on_real_project_venv() -> None:
    mod = _load_fix_venv_module()
    root_venv = Path(__file__).resolve().parents[1] / ".venv"
    ok, chosen = mod.ensure_venv_home(root_venv)
    assert ok is True and chosen is not None and chosen.is_file()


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
    upd = AppUpdater(tmp_path / "state", install_dir=install_dir, current_version="0.3.1")
    upd._launch_helper(installer)

    assert len(captured) == 1
    argv = captured[0]
    assert argv[0] == "powershell.exe" and "-File" in argv
    helper = Path(argv[argv.index("-File") + 1])
    assert helper.suffix == ".ps1" and helper.is_file()
    raw = helper.read_bytes()
    assert raw.startswith(b"\xef\xbb\xbf")  # UTF-8 BOM so PowerShell 5.1 parses Chinese paths
    content = raw.decode("utf-8-sig")
    assert str(install_dir) in content and "/CLOSEAPPLICATIONS" in content
    assert "('/DIR=' + $installDir)" in content


def test_launcher_and_iss_contain_portability_guards() -> None:
    root = Path(__file__).resolve().parents[1]
    cs = (root / "launcher" / "GemBridgeLauncher.cs").read_text(encoding="utf-8")
    assert "gembridge.desktop" in cs and "CreateNoWindow = true" in cs
    assert "ExitCode" in cs and "pythonw.exe" in cs and "python.exe" in cs

    iss = (root / "scripts" / "GemBridgeStudio.iss").read_text(encoding="utf-8-sig")
    assert "UsePreviousAppDir=no" in iss and "CloseApplications=yes" in iss
    assert "fix_venv_home.py" in iss and "CurStepChanged" in iss
