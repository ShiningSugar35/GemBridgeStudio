"""Open Gemini Connector / devmode / home pages in a visible managed profile with auto-allow installed."""

from __future__ import annotations

import asyncio
import contextlib
import json
import webbrowser
from typing import Any

from gembridge.browser.auto_allow import install_auto_allow_via_cdp
from gembridge.browser.cdp_client import CDPClient

_FILL_CONNECTOR_JS = r"""
(async () => {
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const wanted = __WANTED__;
  for (let i = 0; i < 20; i++) {
    const dialogs = Array.from(document.querySelectorAll('[role="dialog"], dialog, .mat-mdc-dialog-container, .mat-dialog-container'));
    const dialog = dialogs.find((d) => /connect to an mcp server|连接.*mcp/i.test((d.innerText || '') + ' ' + (d.getAttribute('aria-label') || '')));
    if (dialog) {
      const input = dialog.querySelector('input[type="url"], input[type="text"], input:not([type]), textarea');
      if (input) {
        const proto = Object.getPrototypeOf(input);
        const setter = Object.getOwnPropertyDescriptor(proto, 'value')?.set || Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set;
        if (setter) setter.call(input, wanted); else input.value = wanted;
        input.dispatchEvent(new Event('input', { bubbles: true }));
        input.dispatchEvent(new Event('change', { bubbles: true }));
        return { filled: true, value: input.value };
      }
    }
    await sleep(500);
  }
  return { filled: false };
})()
"""


async def _wait_ready(client: CDPClient, sid: str | None, timeout_s: float = 12.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        with contextlib.suppress(Exception):
            state = await client.evaluate_js("document.readyState", session_id=sid)
            if state in ("interactive", "complete"):
                return
        await asyncio.sleep(0.3)


def _is_slot_paused(slot: Any) -> bool:
    return bool(getattr(slot, "paused", False) or getattr(slot.config, "paused", False))


def _pick_unpaused_default_slot(slots: dict[str, Any]) -> Any | None:
    candidates = [
        s for s in slots.values() if getattr(s.config, "enabled", False) and not _is_slot_paused(s)
    ]
    if not candidates:
        return None
    from gembridge.browser.usage_ops import slot_is_usable

    usable = [s for s in candidates if slot_is_usable(s)]
    if usable:
        return usable[0]
    healthy = [s for s in candidates if not getattr(s, "needs_human", False)]
    return healthy[0] if healthy else candidates[0]


async def open_gemini_page(
    pool: object,
    url: str,
    *,
    fill_text: str | None = None,
    account_id: str | None = None,
) -> dict[str, object]:
    """Open url in a visible managed-profile browser (always installing auto-allow; never auto-picking paused)."""
    slots = getattr(pool, "slots", {})
    app_names = list(getattr(pool, "app_names", None) or ["GemBridge"])
    if account_id is not None:
        slot = slots.get(account_id)
    else:
        slot = _pick_unpaused_default_slot(slots)

    if slot is not None and slot.hibernated:
        try:
            slot = await pool.ensure_started(slot.config.account_id, visible=True)  # type: ignore[attr-defined]
            assert slot.cdp_client is not None
            sid = await slot.cdp_client.ensure_page_session()
            await install_auto_allow_via_cdp(slot.cdp_client, app_names, session_id=sid)
            await slot.cdp_client.send("Page.navigate", {"url": url}, session_id=sid)
            await _wait_ready(slot.cdp_client, sid)
            await install_auto_allow_via_cdp(slot.cdp_client, app_names, session_id=sid)
            filled = False
            if fill_text:
                js = _FILL_CONNECTOR_JS.replace("__WANTED__", json.dumps(fill_text))
                raw = await slot.cdp_client.evaluate_js(js, session_id=sid)
                filled = bool(isinstance(raw, dict) and raw.get("filled"))
            return {"opened": "managed_profile", "filled": filled, "account_id": slot.config.account_id}
        except Exception as exc:  # noqa: BLE001
            fallback_reason = str(exc)[:200]
    elif slot is not None and not slot.hibernated and slot.visible:
        try:
            ensure_live = getattr(pool, "ensure_live_cdp", None)
            if callable(ensure_live):
                await ensure_live(slot)
            assert slot.cdp_client is not None
            target_id = await slot.cdp_client.create_tab(url)
            sid = await slot.cdp_client.attach_to_target(target_id)
            await install_auto_allow_via_cdp(slot.cdp_client, app_names, session_id=sid)
            await _wait_ready(slot.cdp_client, sid)
            await install_auto_allow_via_cdp(slot.cdp_client, app_names, session_id=sid)
            filled = False
            if fill_text:
                js = _FILL_CONNECTOR_JS.replace("__WANTED__", json.dumps(fill_text))
                raw = await slot.cdp_client.evaluate_js(js, session_id=sid)
                filled = bool(isinstance(raw, dict) and raw.get("filled"))
            return {"opened": "managed_profile", "filled": filled, "account_id": slot.config.account_id}
        except Exception as exc:  # noqa: BLE001
            fallback_reason = str(exc)[:200]
    elif slot is not None and not slot.hibernated and not slot.visible and (
        not getattr(slot, "tabs", None) or getattr(slot, "needs_human", False)
    ) and hasattr(pool, "switch_account_visibility"):
        try:
            slot = await pool.switch_account_visibility(  # type: ignore[attr-defined]
                slot.config.account_id, visible=True, start_url=url
            )
            assert slot.cdp_client is not None
            sid = await slot.cdp_client.ensure_page_session()
            await _wait_ready(slot.cdp_client, sid)
            await install_auto_allow_via_cdp(slot.cdp_client, app_names, session_id=sid)
            filled = False
            if fill_text:
                js = _FILL_CONNECTOR_JS.replace("__WANTED__", json.dumps(fill_text))
                raw = await slot.cdp_client.evaluate_js(js, session_id=sid)
                filled = bool(isinstance(raw, dict) and raw.get("filled"))
            return {"opened": "managed_profile", "filled": filled, "account_id": slot.config.account_id}
        except Exception as exc:  # noqa: BLE001
            fallback_reason = str(exc)[:200]
    elif slot is None:
        fallback_reason = "no unpaused enabled Gemini account available; used system browser"
    else:
        fallback_reason = "managed browser is busy in background; used system browser"
    await asyncio.to_thread(webbrowser.open, url)
    return {"opened": "system_browser", "filled": False, "note": fallback_reason}
