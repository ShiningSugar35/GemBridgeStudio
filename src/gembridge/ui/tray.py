"""Windows system tray integration (pystray + Pillow) with dynamic visibility label."""

from __future__ import annotations

import sys
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class TrayActions:
    console_url: str
    hub_url_provider: Callable[[], str] | None = None
    starter_prompt_provider: Callable[[], str] | None = None
    open_console: Callable[[], None] | None = None
    toggle_visibility: Callable[[], bool | None] | None = None
    is_background_visible: Callable[[], bool] | None = None
    graceful_quit: Callable[[], None] | None = None
    restart: Callable[[], None] | None = None


def create_tray_icon_image(size: int = 64):
    """Draw a minimal geometric GemBridge icon via Pillow."""
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (size, size), (15, 23, 42, 255))
    draw = ImageDraw.Draw(img)
    pad = max(6, size // 8)
    draw.rounded_rectangle(
        [pad, pad, size - pad, size - pad],
        radius=size // 5,
        fill=(37, 99, 235, 255),
    )
    draw.arc(
        [pad * 2, pad * 2, size - pad * 2, size - pad],
        start=180,
        end=360,
        fill=(255, 255, 255, 255),
        width=max(3, size // 12),
    )
    dot_r = max(3, size // 12)
    cy = size // 2 + pad // 2
    draw.ellipse(
        [pad * 2 - dot_r, cy - dot_r, pad * 2 + dot_r, cy + dot_r],
        fill=(56, 189, 248, 255),
    )
    draw.ellipse(
        [size - pad * 2 - dot_r, cy - dot_r, size - pad * 2 + dot_r, cy + dot_r],
        fill=(56, 189, 248, 255),
    )
    return img


class GemBridgeTray:
    """Cross-platform tray wrapper; runs pystray on Windows and no-ops cleanly elsewhere."""

    def __init__(self, actions: TrayActions) -> None:
        self.actions = actions
        self._icon: Any = None
        self._fallback_visible = False

    def is_supported(self) -> bool:
        if sys.platform != "win32":
            return False
        try:
            import PIL  # noqa: F401
            import pystray  # noqa: F401

            return True
        except ImportError:
            return False

    def visibility_menu_label(self) -> str:
        """Dynamic menu text: '后台窗口可见' when hidden (default), '后台窗口不可见' when visible."""
        if self.actions.is_background_visible is not None:
            vis = bool(self.actions.is_background_visible())
        else:
            vis = self._fallback_visible
        return "后台窗口不可见" if vis else "后台窗口可见"

    def handle_open_console(self, _icon: Any = None, _item: Any = None) -> None:
        if self.actions.open_console is not None:
            self.actions.open_console()
        else:
            webbrowser.open(self.actions.console_url)

    def handle_toggle_visibility(self, icon: Any = None, _item: Any = None) -> None:
        if self.actions.toggle_visibility is not None:
            res = self.actions.toggle_visibility()
            if isinstance(res, bool):
                self._fallback_visible = res
            else:
                self._fallback_visible = not self._fallback_visible
        else:
            self._fallback_visible = not self._fallback_visible
        target_icon = icon if icon is not None else self._icon
        upd = getattr(target_icon, "update_menu", None)
        if callable(upd):
            upd()

    def handle_restart(self, _icon: Any = None, _item: Any = None) -> None:
        if self.actions.restart is not None:
            self.actions.restart()

    def handle_quit(self, icon: Any = None, _item: Any = None) -> None:
        if self.actions.graceful_quit is not None:
            self.actions.graceful_quit()
        target_icon = icon if icon is not None else self._icon
        stopper = getattr(target_icon, "stop", None)
        if callable(stopper):
            stopper()

    def build_menu(self) -> Any:
        import pystray

        return pystray.Menu(
            pystray.MenuItem("打开控制台", self.handle_open_console, default=True),
            pystray.MenuItem(
                lambda _item: self.visibility_menu_label(),
                self.handle_toggle_visibility,
            ),
            pystray.Menu.SEPARATOR,
            pystray.MenuItem("重启 GemBridge", self.handle_restart),
            pystray.MenuItem("安全退出", self.handle_quit),
        )

    def run_blocking(self) -> bool:
        if not self.is_supported():
            return False
        import pystray

        menu = self.build_menu()
        self._icon = pystray.Icon("GemBridge", create_tray_icon_image(), "GemBridge Studio", menu)
        self._icon.run()
        return True

    def stop(self) -> None:
        if self._icon is not None:
            self._icon.stop()
