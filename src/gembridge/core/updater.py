"""Lightweight GitHub Releases updater for GemBridge Studio."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import re
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import httpx

from gembridge import __version__

UPDATE_REPO = "ShiningSugar35/GemBridgeStudio"
GITHUB_LATEST_URL = f"https://api.github.com/repos/{UPDATE_REPO}/releases/latest"


@dataclass(slots=True)
class UpdateState:
    state: str = "idle"  # idle|checking|up_to_date|available|downloading|downloaded|installing|error
    current_version: str = __version__
    latest_version: str | None = None
    release_url: str | None = None
    notes: str = ""
    asset_name: str | None = None
    progress: float = 0.0
    error: str | None = None
    checked_at: float | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data.pop("extra", None)
        return data


def _version_tuple(text: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", text.strip().lstrip("vV"))
    return tuple(int(n) for n in nums[:4]) if nums else (0,)


class AppUpdater:
    """Checks GitHub Releases, downloads setup exe, verifies sha256, silent-installs and restarts."""

    def __init__(
        self,
        state_dir: Path,
        *,
        install_dir: Path | None = None,
        current_version: str = __version__,
        api_url: str = GITHUB_LATEST_URL,
    ) -> None:
        self.state_dir = state_dir
        self.install_dir = install_dir or Path(os.environ.get("GEMBRIDGE_INSTALL_DIR") or Path.cwd())
        self.current_version = current_version
        self.api_url = api_url
        self.status = UpdateState(current_version=current_version)
        self._lock = asyncio.Lock()
        self._asset_url: str | None = None
        self._digest_sha256: str | None = None
        self._downloaded_path: Path | None = None

    def to_dict(self) -> dict[str, Any]:
        return self.status.to_dict()

    async def check(self) -> UpdateState:
        async with self._lock:
            if self.status.state == "downloading":
                return self.status
            self.status.state = "checking"
            self.status.error = None
            try:
                async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
                    resp = await client.get(
                        self.api_url,
                        headers={
                            "Accept": "application/vnd.github+json",
                            "User-Agent": f"GemBridgeStudio/{self.current_version}",
                        },
                    )
                if resp.status_code != 200:
                    self.status.state = "idle" if resp.status_code != 404 else "up_to_date"
                    self.status.checked_at = time.time()
                    return self.status
                data = resp.json()
                tag = str(data.get("tag_name") or data.get("name") or "")
                latest = tag.lstrip("vV")
                assets = data.get("assets") or []
                setup = next(
                    (
                        a
                        for a in assets
                        if str(a.get("name", "")).lower().endswith(".exe")
                        and ("setup" in str(a.get("name", "")).lower() or "install" in str(a.get("name", "")).lower())
                    ),
                    None,
                )
                if setup is None:
                    setup = next(
                        (a for a in assets if str(a.get("name", "")).lower().endswith(".exe")), None
                    )
                self.status.latest_version = latest or None
                self.status.release_url = data.get("html_url")
                self.status.notes = str(data.get("body") or "")[:2000]
                self.status.checked_at = time.time()
                self.status.progress = 0.0
                self._downloaded_path = None
                if latest and _version_tuple(latest) > _version_tuple(self.current_version) and setup:
                    self.status.state = "available"
                    self.status.asset_name = str(setup.get("name") or "")
                    self._asset_url = str(setup.get("browser_download_url") or "")
                    digest = str(setup.get("digest") or "")
                    self._digest_sha256 = digest.split(":", 1)[1] if digest.startswith("sha256:") else None
                    sha_asset = next(
                        (
                            a
                            for a in assets
                            if str(a.get("name", "")).lower()
                            in {
                                f"{self.status.asset_name}.sha256".lower(),
                                f"{self.status.asset_name}.sha256sum".lower(),
                            }
                        ),
                        None,
                    )
                    if sha_asset and sha_asset.get("browser_download_url"):
                        self.status.extra["sha_url"] = str(sha_asset["browser_download_url"])
                else:
                    self.status.state = "up_to_date"
            except Exception as exc:  # noqa: BLE001 - update checks never disturb the app
                self.status.state = "error"
                self.status.error = str(exc)[:200]
                self.status.checked_at = time.time()
            return self.status

    async def _expected_sha256(self, client: httpx.AsyncClient) -> str | None:
        if self._digest_sha256:
            return self._digest_sha256.lower()
        sha_url = self.status.extra.get("sha_url")
        if not sha_url:
            return None
        with contextlib.suppress(Exception):
            resp = await client.get(sha_url, follow_redirects=True, timeout=15.0)
            if resp.status_code == 200:
                token = resp.text.strip().split()[0] if resp.text.strip() else ""
                if re.fullmatch(r"[0-9a-fA-F]{64}", token):
                    return token.lower()
        return None

    async def download(self) -> Path:
        if not self._asset_url or not self.status.asset_name:
            raise RuntimeError("没有可下载的更新包，请先检查更新。")
        update_dir = self.state_dir / "updates"
        update_dir.mkdir(parents=True, exist_ok=True)
        target = update_dir / self.status.asset_name
        self.status.state = "downloading"
        self.status.progress = 0.0
        self.status.error = None
        try:
            async with httpx.AsyncClient(timeout=None, follow_redirects=True) as client:
                expected = await self._expected_sha256(client)
                async with client.stream("GET", self._asset_url, timeout=60.0) as resp:
                    resp.raise_for_status()
                    total = int(resp.headers.get("content-length") or 0)
                    size = 0
                    hasher = hashlib.sha256()
                    tmp = target.with_suffix(target.suffix + ".part")
                    with tmp.open("wb") as fh:
                        async for chunk in resp.aiter_bytes(256 * 1024):
                            fh.write(chunk)
                            hasher.update(chunk)
                            size += len(chunk)
                            if total > 0:
                                self.status.progress = round(min(99.0, size * 100.0 / total), 1)
                    if expected and hasher.hexdigest().lower() != expected:
                        tmp.unlink(missing_ok=True)
                        raise RuntimeError("更新包校验失败（SHA256 不匹配）")
                    os.replace(tmp, target)
            self.status.progress = 100.0
            self.status.state = "downloaded"
            self._downloaded_path = target
            return target
        except Exception as exc:
            self.status.state = "error"
            self.status.error = str(exc)[:200]
            raise

    def _launch_helper(self, installer: Path) -> None:
        launch_exe = self.install_dir / "GemBridge.exe"
        pid = os.getpid()
        if os.name == "nt":
            # UTF-8 with BOM .ps1 handles non-ASCII install paths (e.g. D:\软件\...) safely,
            # unlike ASCII .cmd files which crash on Chinese characters.
            helper = installer.with_suffix(".update.ps1")

            def psq(value: Path) -> str:
                return "'" + str(value).replace("'", "''") + "'"

            lines = [
                f"$oldPid = {pid}",
                "$deadline = (Get-Date).AddSeconds(60)",
                "while ((Get-Process -Id $oldPid -ErrorAction SilentlyContinue) -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 500 }",
                "Start-Sleep -Milliseconds 800",
                f"$installer = {psq(installer)}",
                f"$installDir = {psq(self.install_dir)}",
                f"$launchExe = {psq(launch_exe)}",
                "$args = @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART','/SP-','/CLOSEAPPLICATIONS','/NORESTARTAPPLICATIONS', ('/DIR=' + $installDir))",
                "Start-Process -FilePath $installer -ArgumentList $args -Wait",
            ]
            if launch_exe.is_file():
                lines.append("if (Test-Path -LiteralPath $launchExe) { Start-Process -FilePath $launchExe -WorkingDirectory $installDir }")
            helper.write_text("\r\n".join(lines) + "\r\n", encoding="utf-8-sig")
            flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
            subprocess.Popen(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-WindowStyle",
                    "Hidden",
                    "-File",
                    str(helper),
                ],
                creationflags=flags,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
        else:
            # Minimal POSIX fallback: replace installer path and exit (dev environments).
            sys.stderr.write(f"Update installer ready: {installer}\n")

    async def install(self) -> Path:
        if self.status.state == "available":
            installer = await self.download()
        elif self.status.state == "downloaded" and self._downloaded_path is not None:
            installer = self._downloaded_path
        else:
            raise RuntimeError("当前没有已下载的更新包。")
        self.status.state = "installing"
        self._launch_helper(installer)
        return installer
