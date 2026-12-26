"""Repair a relocated .venv's pyvenv.cfg 'home' path and verify it can import GemBridge.

Used by the Inno Setup installer after copying files, because a .venv copied from a
build machine stores an absolute 'home = <build python dir>' in pyvenv.cfg. On a target
machine without that exact path, .venv\\Scripts\\pythonw.exe cannot start Python at all.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path


def _default_works(py_exe: Path) -> bool:
    if not py_exe.is_file():
        return False
    try:
        proc = subprocess.run(
            [
                str(py_exe),
                "-c",
                "import encodings, sys; assert sys.version_info[:2] == (3, 12)",
            ],
            capture_output=True,
            timeout=10,
            check=False,
        )
        return proc.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _default_check_env(venv_python: Path) -> bool:
    try:
        proc = subprocess.run(
            [str(venv_python), "-c", "import gembridge, webview"],
            capture_output=True,
            timeout=25,
            check=False,
        )
        return proc.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _probe_base_executable(cmd: list[str]) -> Path | None:
    try:
        proc = subprocess.run(cmd, capture_output=True, timeout=10, check=False, text=True)
    except (OSError, subprocess.SubprocessError):
        return None
    out = (proc.stdout or "").strip().splitlines()
    return Path(out[-1].strip()) if proc.returncode == 0 and out else None


def discover_candidates(current_home: str) -> list[Path]:
    cands: list[Path] = []
    if current_home:
        cands.append(Path(current_home) / "python.exe")
    for cmd in (
        ["py", "-3.12", "-c", "import sys; print(sys.executable)"],
        ["py", "-3", "-c", "import sys; print(sys.executable)"],
    ):
        found = _probe_base_executable(cmd)
        if found is not None:
            cands.append(found)
    for name in ("python.exe", "python"):
        which = shutil.which(name)
        if which:
            cands.append(Path(which))
    if os.name == "nt":
        try:
            import winreg

            for hive in (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE):
                for sub in (
                    r"SOFTWARE\Python\PythonCore\3.12\InstallPath",
                    r"SOFTWARE\WOW6432Node\Python\PythonCore\3.12\InstallPath",
                ):
                    try:
                        with winreg.OpenKey(hive, sub) as key:
                            val, _ = winreg.QueryValueEx(key, "")
                            if val:
                                cands.append(Path(str(val)) / "python.exe")
                    except OSError:
                        continue
        except ImportError:
            pass
        local = os.environ.get("LOCALAPPDATA")
        if local:
            cands.append(Path(local) / "Programs" / "Python" / "Python312" / "python.exe")
    cands.extend(
        [
            Path(r"C:\Program Files\Python312\python.exe"),
            Path(r"C:\Python312\python.exe"),
        ]
    )
    seen: set[str] = set()
    unique: list[Path] = []
    for c in cands:
        key = str(c).strip().lower()
        if key and key not in seen:
            seen.add(key)
            unique.append(c)
    return unique


def ensure_venv_home(
    venv_dir: Path,
    *,
    candidates: list[Path] | None = None,
    works: Callable[[Path], bool] | None = None,
    check_env: Callable[[Path], bool] | None = None,
) -> tuple[bool, Path | None]:
    """Point pyvenv.cfg 'home' at a working Python 3.12 dir, then verify venv imports."""
    venv_dir = Path(venv_dir)
    cfg_path = venv_dir / "pyvenv.cfg"
    verifier = works or _default_works
    env_checker = check_env or _default_check_env
    raw = cfg_path.read_text(encoding="utf-8", errors="replace") if cfg_path.is_file() else ""
    current_home = ""
    for line in raw.splitlines():
        if line.strip().lower().startswith("home") and "=" in line:
            current_home = line.split("=", 1)[1].strip()
            break

    pool = candidates if candidates is not None else discover_candidates(current_home)
    chosen: Path | None = None
    for cand in pool:
        cand = Path(cand)
        if verifier(cand):
            chosen = cand
            break
    if chosen is None:
        return False, None

    new_home = str(chosen.parent.resolve())
    lines = raw.splitlines()
    replaced = False
    for i, line in enumerate(lines):
        if line.strip().lower().startswith("home") and "=" in line:
            lines[i] = f"home = {new_home}"
            replaced = True
            break
    if not replaced:
        lines.insert(0, f"home = {new_home}")
    cfg_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    venv_python = venv_dir / "Scripts" / "python.exe"
    ok = env_checker(venv_python)
    return ok, chosen


def main(argv: list[str]) -> int:
    if not argv:
        print("usage: fix_venv_home.py <venv_dir>", file=sys.stderr)
        return 2
    ok, chosen = ensure_venv_home(Path(argv[0]))
    print(f"home python: {chosen} healthy={ok}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
