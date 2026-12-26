"""Drop legacy placeholder Gemini accounts that were never logged in."""

from __future__ import annotations

import contextlib
import logging
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Any


def cleanup_stale_login_profiles(
    storage_root: Path,
    *,
    active_dirs: set[Path] = set(),  # noqa: B006 - never mutated; spec signature default
    max_age_s: float = 3600.0,
) -> list[str]:
    """Remove expired temporary login-* browser profiles not currently in active use."""
    profiles_root = Path(storage_root) / "profiles"
    if not profiles_root.is_dir():
        return []
    active_resolved: set[Path] = set()
    for d in active_dirs or set():
        with contextlib.suppress(OSError):
            active_resolved.add(Path(d).resolve())
    removed: list[str] = []
    now = time.time()
    for child in profiles_root.iterdir():
        if not child.is_dir() or not child.name.startswith("login-"):
            continue
        resolved = child.resolve()
        if resolved in active_resolved or child in active_dirs:
            continue
        try:
            mtime = child.stat().st_mtime
        except OSError:
            continue
        if (now - mtime) < float(max_age_s):
            continue
        shutil.rmtree(str(child), ignore_errors=True)
        if not child.exists():
            removed.append(str(child))
    return removed

logger = logging.getLogger(__name__)


def profile_has_google_login(profile_dir: Path | None) -> bool:
    if profile_dir is None or not profile_dir.is_dir():
        return False
    for rel in ("Default/Network/Cookies", "Default/Cookies"):
        db = profile_dir / rel
        if not db.is_file():
            continue
        tmp = Path(tempfile.gettempdir()) / f"gb_ck_{abs(hash(str(db)))}.sqlite"
        try:
            shutil.copy2(db, tmp)
            con = sqlite3.connect(str(tmp))
            try:
                rows = con.execute(
                    "select count(*) from cookies where host_key like '%google%' "
                    "or host_key like '%gemini%'"
                ).fetchone()
            finally:
                con.close()
            return bool(rows and rows[0] >= 3)
        except Exception:
            logger.debug("cookie probe failed for %s", db, exc_info=True)
            continue
        finally:
            with contextlib.suppress(OSError):
                tmp.unlink(missing_ok=True)
    return False


def prune_placeholder_accounts(pool: Any, cfg: Any, hub: Any, cfg_store: Any) -> list[str]:
    """Remove accounts with no detected email and no real Google login cookies."""
    removed: list[str] = []
    for acct in list(cfg.accounts):
        if acct.email:
            continue
        slot = pool.slots.get(acct.account_id)
        profile = Path(slot.profile_dir) if slot is not None else (
            Path(acct.profile_dir) if acct.profile_dir else None
        )
        if slot is not None and profile is None:
            profile = slot.profile_dir
        if profile is not None and profile_has_google_login(Path(profile)):
            continue
        removed.append(acct.account_id)
        pool.slots.pop(acct.account_id, None)
        hub.auth.worker_keys.pop(acct.account_id, None)
        cfg.worker_keys.pop(acct.account_id, None)
    if removed:
        cfg.accounts = [a for a in cfg.accounts if a.account_id not in removed]
        cfg_store.save(cfg)
    return removed
