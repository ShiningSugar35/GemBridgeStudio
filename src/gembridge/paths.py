"""Central portable data-root, runtime-state, browser-profile, and plugin path resolution."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import platformdirs

LOCATOR_FILENAME = "gembridge.paths.json"


def project_root() -> Path:
    """Install/executable root directory (works for both source and PyInstaller frozen builds)."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[2]


def locator_candidates() -> list[Path]:
    candidates: list[Path] = []
    if len(sys.argv) > 0 and sys.argv[0]:
        with_path = Path(sys.argv[0]).resolve()
        if with_path.suffix.lower() in (".exe", ".py", ".pyw"):
            candidates.append(with_path.parent / LOCATOR_FILENAME)
    candidates.append(project_root() / LOCATOR_FILENAME)
    return candidates


def locator_file() -> Path | None:
    for cand in locator_candidates():
        if cand.is_file():
            return cand
    return None


def read_locator() -> dict[str, Any]:
    path = locator_file()
    if path is None:
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def write_locator(locator_path: Path, data: dict[str, Any]) -> None:
    locator_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = locator_path.with_suffix(locator_path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=True, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, locator_path)


def _legacy_root() -> Path:
    return Path(platformdirs.user_data_dir("GemBridge", appauthor=False))


def data_root() -> Path:
    env_root = os.environ.get("GEMBRIDGE_DATA_DIR", "").strip()
    if env_root:
        return Path(env_root)
    loc = read_locator()
    if loc.get("data_root"):
        return Path(str(loc["data_root"]))
    return _legacy_root()


def state_dir() -> Path:
    """Directory holding config.json, instance.json, logs/, runs/."""
    env_root = os.environ.get("GEMBRIDGE_DATA_DIR", "").strip()
    if env_root:
        return Path(env_root)
    root = data_root()
    if locator_file() is not None:
        return root / "app"
    if (root / "config.json").is_file():
        return root  # legacy pre-migration single-folder layout
    return root / "app"


def browser_storage_dir() -> Path:
    env_dir = os.environ.get("GEMBRIDGE_BROWSER_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    env_root = os.environ.get("GEMBRIDGE_DATA_DIR", "").strip()
    if env_root:
        return Path(env_root)
    root = data_root()
    if locator_file() is None and state_dir() == root:
        return root  # legacy pre-migration layout kept profiles/ at root
    return root / "browser"


def plugin_dir() -> Path:
    env_dir = os.environ.get("GEMBRIDGE_PLUGIN_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    env_root = os.environ.get("GEMBRIDGE_DATA_DIR", "").strip()
    if env_root:
        return Path(env_root) / "antigravity" / "gembridge"
    return data_root() / "antigravity" / "gembridge"
