"""Dynamic zero-config Chromium binary and writable profile/cache locator."""

from __future__ import annotations

import contextlib
import os
import platform
import shutil
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import platformdirs

BrowserKind = Literal["chrome", "edge", "chromium", "brave"]

# Preference order: Chrome -> Edge -> Chromium -> Brave
BROWSER_PRIORITY: tuple[BrowserKind, ...] = ("chrome", "edge", "chromium", "brave")

_WIN_APP_PATH_EXES: dict[BrowserKind, str] = {
    "chrome": "chrome.exe",
    "edge": "msedge.exe",
    "chromium": "chrome.exe",
    "brave": "brave.exe",
}

_WIN_RELATIVE_CANDIDATES: list[tuple[BrowserKind, str]] = [
    ("chrome", r"Google\Chrome\Application\chrome.exe"),
    ("edge", r"Microsoft\Edge\Application\msedge.exe"),
    ("chromium", r"Chromium\Application\chrome.exe"),
    ("brave", r"BraveSoftware\Brave-Browser\Application\brave.exe"),
]

_LINUX_CANDIDATES: list[tuple[BrowserKind, tuple[str, ...]]] = [
    (
        "chrome",
        (
            "google-chrome",
            "google-chrome-stable",
            "/usr/bin/google-chrome",
            "/usr/bin/google-chrome-stable",
            "/opt/google/chrome/chrome",
        ),
    ),
    (
        "edge",
        (
            "microsoft-edge",
            "microsoft-edge-stable",
            "/usr/bin/microsoft-edge",
            "/usr/bin/microsoft-edge-stable",
        ),
    ),
    (
        "chromium",
        (
            "chromium",
            "chromium-browser",
            "/usr/bin/chromium",
            "/usr/bin/chromium-browser",
            "/snap/bin/chromium",
            "/var/lib/flatpak/exports/bin/org.chromium.Chromium",
        ),
    ),
    (
        "brave",
        (
            "brave-browser",
            "/usr/bin/brave-browser",
            "/snap/bin/brave",
            "/var/lib/flatpak/exports/bin/com.brave.Browser",
        ),
    ),
]


@dataclass(frozen=True, slots=True)
class BrowserBinary:
    kind: BrowserKind
    path: str
    source: str = "path"
    version: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedEnvironment:
    binary: BrowserBinary | None
    storage_root: Path
    profile_root: Path
    platform_name: str
    architecture: str


@dataclass(frozen=True, slots=True)
class VerifiedProfileInfo:
    profile_path: str | None
    browser_version: str | None
    account_email: str | None
    account_label: str | None


def _default_is_file(path: Path) -> bool:
    try:
        return path.is_file()
    except OSError:
        return False


def _probe_writable_dir(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        probe = path / ".gb_write_test"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return True
    except OSError:
        return False


def _free_bytes(path: Path) -> int:
    try:
        target = path if path.exists() else path.parent
        return int(shutil.disk_usage(target).free)
    except OSError:
        return 0


def _discover_windows_registry_exes() -> list[BrowserBinary]:
    if sys.platform != "win32":
        return []
    import winreg

    found: list[BrowserBinary] = []
    subkeys = (
        r"SOFTWARE\Microsoft\Windows\CurrentVersion\App Paths",
        r"SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\App Paths",
    )
    hives = (winreg.HKEY_CURRENT_USER, winreg.HKEY_LOCAL_MACHINE)
    for kind in ("chrome", "edge", "brave"):
        exe = _WIN_APP_PATH_EXES[kind]
        for hive in hives:
            for base in subkeys:
                try:
                    with winreg.OpenKey(hive, f"{base}\\{exe}") as key:
                        val, _ = winreg.QueryValueEx(key, "")
                        if val and Path(val).is_file():
                            found.append(BrowserBinary(kind=kind, path=str(val), source="registry"))
                except OSError:
                    continue
    return found


def _iter_windows_drive_roots() -> list[Path]:
    if os.name != "nt":
        return []
    roots: list[Path] = []
    for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ":
        cand = Path(f"{letter}:\\")
        try:
            if cand.exists():
                roots.append(cand)
        except OSError:
            continue
    return roots


class BrowserEnvironmentResolver:
    """Zero-config cross-platform Chromium binary and profile storage resolver."""

    def __init__(
        self,
        *,
        is_file: Callable[[Path], bool] | None = None,
        which: Callable[[str], str | None] | None = None,
        env: dict[str, str] | None = None,
        use_registry: bool = True,
    ) -> None:
        self._is_file = is_file or _default_is_file
        self._which = which or shutil.which
        self._env = env if env is not None else dict(os.environ)
        self._use_registry = use_registry

    def discover_browsers(
        self,
        *,
        platform_override: str | None = None,
        extra_roots: Iterable[Path] = (),
    ) -> list[BrowserBinary]:
        """Discover installed Chromium browsers ordered Chrome -> Edge -> Chromium -> Brave."""
        plat = platform_override or sys.platform
        seen: set[str] = set()
        found: list[BrowserBinary] = []

        def _add(kind: BrowserKind, path_str: str, source: str) -> None:
            norm = os.path.normcase(os.path.normpath(path_str))
            if norm not in seen:
                seen.add(norm)
                found.append(BrowserBinary(kind=kind, path=path_str, source=source))

        if plat == "win32":
            # 1. Registry (native 64-bit & WOW6432Node)
            if platform_override is None and self._use_registry:
                for b in _discover_windows_registry_exes():
                    _add(b.kind, b.path, b.source)
            # 2. PATH lookup
            for kind, exe in _WIN_APP_PATH_EXES.items():
                if kind == "chromium":
                    continue
                hit = self._which(exe)
                if hit:
                    _add(kind, hit, "path")
            # 3. Standard + custom drives
            search_bases: list[Path] = []
            for env_key in ("ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"):
                val = self._env.get(env_key)
                if val:
                    search_bases.append(Path(val))
            search_bases.extend(extra_roots)
            if platform_override is None:
                for drive in _iter_windows_drive_roots():
                    search_bases.extend(
                        [drive / "Program Files", drive / "Program Files (x86)", drive / "软件"]
                    )
            for base in search_bases:
                for kind, rel in _WIN_RELATIVE_CANDIDATES:
                    cand = base / rel
                    if self._is_file(cand):
                        _add(kind, str(cand), "drive_scan")
        else:
            # Linux / POSIX (PATH, /usr/bin, Snap, Flatpak)
            home = Path(self._env.get("HOME") or str(Path.home()))
            user_flatpak = home / ".local" / "share" / "flatpak" / "exports" / "bin"
            for kind, candidates in _LINUX_CANDIDATES:
                for cand in candidates:
                    if cand.startswith("/"):
                        p = Path(cand)
                        if self._is_file(p):
                            src = "snap" if "/snap/" in cand else ("flatpak" if "flatpak" in cand else "system")
                            _add(kind, str(p), src)
                    else:
                        hit = self._which(cand)
                        if hit:
                            _add(kind, hit, "path")
            for kind, app_id in (
                ("chromium", "org.chromium.Chromium"),
                ("brave", "com.brave.Browser"),
            ):
                fp = user_flatpak / app_id
                if self._is_file(fp):
                    _add(kind, str(fp), "flatpak")
            for root in extra_roots:
                for kind, rel in (
                    ("chrome", "google-chrome"),
                    ("edge", "microsoft-edge"),
                    ("chromium", "chromium"),
                    ("brave", "brave-browser"),
                ):
                    p = root / rel
                    if self._is_file(p):
                        _add(kind, str(p), "custom")

        priority_rank = {kind: idx for idx, kind in enumerate(BROWSER_PRIORITY)}
        found.sort(key=lambda b: priority_rank.get(b.kind, 99))
        return found

    def pick_best_browser(
        self,
        *,
        platform_override: str | None = None,
        extra_roots: Iterable[Path] = (),
    ) -> BrowserBinary | None:
        browsers = self.discover_browsers(
            platform_override=platform_override,
            extra_roots=extra_roots,
        )
        return browsers[0] if browsers else None

    def select_storage_root(self, *, candidates: Iterable[Path] = ()) -> Path:
        """Select optimal writable persistent user data directory by free disk space."""
        pool: list[Path] = list(candidates)
        browser_override = self._env.get("GEMBRIDGE_BROWSER_DIR")
        if browser_override and _probe_writable_dir(Path(browser_override)):
            return Path(browser_override)
        override = self._env.get("GEMBRIDGE_DATA_DIR")
        if override and _probe_writable_dir(Path(override)):
            # An explicit user override always wins over the free-space heuristic.
            return Path(override)
        if override:
            pool.append(Path(override))
        with contextlib.suppress(Exception):
            from gembridge import paths as gb_paths

            if gb_paths.locator_file() is not None:
                rooted = gb_paths.browser_storage_dir()
                if _probe_writable_dir(rooted):
                    return rooted
        pool.append(Path(platformdirs.user_data_dir("GemBridge", appauthor=False)))
        if os.name != "nt":
            xdg = self._env.get("XDG_DATA_HOME")
            if xdg:
                pool.append(Path(xdg) / "gembridge")
            pool.append(Path.home() / ".local" / "share" / "gembridge")

        best_path: Path | None = None
        best_score = -1
        seen: set[str] = set()
        for raw in pool:
            key = os.path.normcase(os.path.normpath(str(raw)))
            if key in seen:
                continue
            seen.add(key)
            if not _probe_writable_dir(raw):
                continue
            score = _free_bytes(raw)
            if score > best_score:
                best_score = score
                best_path = raw
        if best_path is None:
            fallback = Path.home() / ".gembridge-data"
            fallback.mkdir(parents=True, exist_ok=True)
            return fallback
        return best_path

    def profile_dir_for_account(self, account_id: str, *, storage_root: Path | None = None) -> Path:
        """Return isolated persistent --user-data-dir path for one account slot."""
        safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in account_id).strip("_")
        if not safe:
            safe = "default"
        root = storage_root or self.select_storage_root()
        target = root / "profiles" / safe
        target.mkdir(parents=True, exist_ok=True)
        return target

    def resolve(self) -> ResolvedEnvironment:
        storage_root = self.select_storage_root()
        return ResolvedEnvironment(
            binary=self.pick_best_browser(),
            storage_root=storage_root,
            profile_root=storage_root / "profiles",
            platform_name=sys.platform,
            architecture=platform.machine(),
        )

    @staticmethod
    def build_launch_flags(
        profile_dir: Path,
        cdp_port: int,
        *,
        background_anti_occlusion: bool = True,
        start_url: str = "https://gemini.google.com/app",
    ) -> list[str]:
        """Build Chromium launch arguments with anti-occlusion and dedicated CDP port."""
        flags = [
            f"--remote-debugging-port={int(cdp_port)}",
            "--remote-debugging-address=127.0.0.1",
            f"--user-data-dir={profile_dir}",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-popup-blocking",
            "--disable-sync",
        ]
        if background_anti_occlusion:
            flags.extend(
                [
                    "--disable-background-timer-throttling",
                    "--disable-renderer-backgrounding",
                    "--disable-backgrounding-occluded-windows",
                    "--disable-features=CalculateNativeWinOcclusion",
                    "--disable-notifications",
                    "--no-service-autorun",
                    "--disable-infobars",
                    "--do-not-de-elevate",
                ]
            )
        if start_url:
            flags.append(start_url)
        return flags

    @staticmethod
    async def probe_active_profile_via_cdp(cdp_client: Any) -> VerifiedProfileInfo:
        """Query live CDP Browser.getVersion and DOM to confirm exact Profile Path & account."""
        version_resp = await cdp_client.send("Browser.getVersion")
        browser_version = (version_resp or {}).get("product")
        js = (
            "(() => {"
            "  const profileEl = document.querySelector('#profile_path');"
            "  const acct = document.querySelector('a[aria-label*=\"@\"], button[aria-label*=\"@\"]');"
            "  const label = acct ? (acct.getAttribute('aria-label') || '') : '';"
            "  const m = label.match(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}/);"
            "  return {"
            "    profile_path: profileEl ? profileEl.textContent.trim() : null,"
            "    account_email: m ? m[0] : null,"
            "    account_label: label ? label.slice(0, 120) : null"
            "  };"
            "})()"
        )
        raw_info = await cdp_client.evaluate_js(js)
        info = raw_info if isinstance(raw_info, dict) else {}
        return VerifiedProfileInfo(
            profile_path=info.get("profile_path"),
            browser_version=browser_version,
            account_email=info.get("account_email"),
            account_label=info.get("account_label"),
        )
