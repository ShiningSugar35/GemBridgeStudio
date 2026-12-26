"""Windows system tray integration (pystray + Pillow) with graceful Linux no-op."""

from __future__ import annotations

import shutil
import subprocess
import sys
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass


def _copy_to_clipboard(text: str) -> bool:
    if sys.platform == "win32":
        clip = shutil.which("clip")
        if clip:
            subprocess.run([clip], input=text.encode("utf-16-le"), check=False)
            return True
    elif shutil.which("xclip"):
        subprocess.run(["xclip", "-selection", "clipboard"], input=text.encode("utf-8"), check=False)
        return True
    elif shutil.which("pbcopy"):
        subprocess.run(["pbcopy"], input=text.encode("utf-8"), check=False)
        return True
    return False


@dataclass(slots=True)
class TrayActions:
    console_url: str
    hub_url_provider: Callable[[], str]
    starter_prompt_provider: Callable[[], str]
    open_console: Callable[[], None] | None = None
    toggle_visibility: Callable[[], None] | None = None
    graceful_quit: Callable[[], None] | None = None
    restart: Callable[[], None] | None = None


def create_tray_icon_image(size: int = 64):
    """Draw a minimal geometric GemBridge icon via Pillow."""
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (size, size), (15, 23, 42, 255))
    draw = ImageDraw.Draw(img)
    pad = max(6, size // 8)
    draw.rounded_rectangle([pad, pad, size - pad, size - pad], radius=size // 5, fill=(37, 99, 235, 255))
    # Bridge arc
    draw.arc(
        [pad * 2, pad * 2, size - pad * 2, size - pad],
        start=180,
        end=360,
        fill=(255, 255, 255, 255),
        width=max(3, size // 12),
    )
    dot_r = max(3, size // 12)
    cy = size // 2 + pad // 2
    draw.ellipse([pad * 2 - dot_r, cy - dot_r, pad * 2 + dot_r, cy + dot_r], fill=(56, 189, 248, 255))
    draw.ellipse(
        [size - pad * 2 - dot_r, cy - dot_r, size - pad * 2 + dot_r, cy + dot_r],
        fill=(56, 189, 248, 255),
    )
    return img


class GemBridgeTray:
    """Cross-platform tray wrapper; runs pystray on Windows and no-ops cleanly elsewhere."""

    def __init__(self, actions: TrayActions) -> None:
        self.actions = actions
        self._icon = None

    def is_supported(self) -> bool:
        if sys.platform != "win32":
            return False
        try:
            import PIL  # noqa: F401
            import pystray  # noqa: F401

            return True
        except ImportError:
            return False

    def run_blocking(self) -> bool:
        if not self.is_supported():
            return False
        import pystray

        def _open_console(icon, item) -> None:
            if self.actions.open_console is not None:
                self.actions.open_console()
            else:
                webbrowser.open(self.actions.console_url)

        def _copy_hub(icon, item) -> None:
            hub_url = self.actions.hub_url_provider()
            token = hub_url.split("/hub/", 1)[1] if "/hub/" in hub_url else hub_url.rsplit("/", 1)[-1]
            _copy_to_clipboard(token)

        def _toggle_vis(icon, item) -> None:
            if self.actions.toggle_visibility is not None:
                self.actions.toggle_visibility()

        def _restart(icon, item) -> None:
            if self.actions.restart is not None:
                self.actions.restart()

        def _quit(icon, item) -> None:
            if self.actions.graceful_quit is not None:
                self.actions.graceful_quit()
            icon.stop()

        menu = pystray.Menu(
            pystray.MenuItem("打开控制台", _open_console, default=True),
            pystray.MenuItem("复制 Hub 令牌", _copy_hub),
            pystray.MenuItem("切换后台窗口可见性", _toggle_vis),
            pystray.Menu.SEPARATOR,
            pystray.MenuItem("重启 GemBridge（应用新端口）", _restart),
            pystray.MenuItem("安全退出（保存登录态）", _quit),
        )
        self._icon = pystray.Icon("GemBridge", create_tray_icon_image(), "GemBridge Studio", menu)
        self._icon.run()
        return True

    def stop(self) -> None:
        if self._icon is not None:
            self._icon.stop()
